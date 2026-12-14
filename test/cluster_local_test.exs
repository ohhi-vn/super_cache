defmodule SuperCache.ClusterLocalTest do
  @moduledoc """
  Single-node coverage for cluster subsystems.

  No real peers are used: remote nodes are simulated with non-connectable
  fake names (erpc fails fast, exercising the graceful-failure branches),
  and partition maps / ETS state are planted directly.
  """

  use ExUnit.Case, async: false

  alias SuperCache.Cluster.{
    DistributedHelpers,
    DistributedStore,
    HealthMonitor,
    Manager,
    Metrics,
    NodeMonitor,
    Replicator,
    Router,
    Stats,
    ThreePhaseCommit,
    TxnRegistry,
    WAL
  }

  alias SuperCache.Cluster.Raft.Group
  alias SuperCache.Cluster.Raft.System, as: RaftSystem
  alias SuperCache.Cluster.Raft.Topology
  alias SuperCache.{Partition, Storage}
  alias SuperCache.Test.RaftAdapterFake
  @pt_partition_map {Manager, :partition_map}

  # ── Shared setup ─────────────────────────────────────────────────────────────

  defp ensure_local_cache! do
    # Always force a restart with THIS module's config — neighbouring test
    # files leave different key_pos/num_partition globals behind.
    SuperCache.stop()
    Process.sleep(30)

    SuperCache.start!(key_pos: 0, partition_pos: 0, num_partition: 4)
    Process.sleep(30)
    :ok
  end

  defp plant_map(map) do
    original = :persistent_term.get(@pt_partition_map, nil)
    :persistent_term.put(@pt_partition_map, map)

    on_exit(fn ->
      if original,
        do: :persistent_term.put(@pt_partition_map, original),
        else: :persistent_term.erase(@pt_partition_map)
    end)

    :ok
  end

  # ── Manager ──────────────────────────────────────────────────────────────────

  describe "Manager" do
    test "get_replicas/1 falls back to self when no map is published" do
      original = :persistent_term.get(@pt_partition_map, nil)

      try do
        :persistent_term.erase(@pt_partition_map)
        assert {self_node, []} = Manager.get_replicas(0)
        assert self_node == node()
      after
        if original, do: :persistent_term.put(@pt_partition_map, original)
      end
    end

    test "node_up/1 for self adds it to membership" do
      Manager.node_up(node())
      Process.sleep(50)
      assert node() in Manager.live_nodes()
    end

    test "node_down/1 removes a member but always keeps self" do
      Manager.node_up(:manager_fake@host)
      Process.sleep(80)
      # Fake node cannot pass the health check so it never joins; force it via
      # a direct cast is not possible — instead verify node_down of unknown
      # and self are safe no-ops.
      Manager.node_down(:never_was_member@host)
      Manager.node_down(node())
      Process.sleep(50)
      assert node() in Manager.live_nodes()
    end

    test "full_sync/0 is a safe no-op without peers" do
      assert :ok = Manager.full_sync()
      Process.sleep(20)
    end

    test "replication_mode/0 defaults to :async" do
      original = SuperCache.Config.get_config(:replication_mode, :unset)

      try do
        SuperCache.Config.delete_config(:replication_mode)
        assert :async = Manager.replication_mode()
      after
        if original != :unset, do: SuperCache.Config.set_config(:replication_mode, original)
      end
    end

    test "handle_info swallows stray messages" do
      send(Manager, :stray_message)
      Process.sleep(10)
      assert Process.whereis(Manager)
    end

    test "node_up/1 increments the membership change counter" do
      before = Stats.reliability().membership_changes

      Manager.node_up(node())
      Process.sleep(50)

      assert Stats.reliability().membership_changes >= before + 1
    end

    test "donor_for/4 selects exactly one deterministic donor" do
      live = MapSet.new([node(), :donor_primary@host, :donor_replica@host])
      target = :joining@host

      assert Manager.donor_for(:donor_primary@host, [:donor_replica@host], target, live) ==
               :donor_primary@host

      assert Manager.donor_for(:dead_primary@host, [:donor_replica@host], target, live) ==
               :donor_replica@host

      # The primary is the target, so the first live replica donates.
      assert Manager.donor_for(target, [:donor_primary@host], target, live) ==
               :donor_primary@host

      refute Manager.donor_for(:dead_primary@host, [:dead_replica@host], target, live)
    end

    test "manager restart in raft mode refreshes the topology status" do
      ensure_local_cache!()
      previous_mode = SuperCache.Config.get_config(:replication_mode, :async)
      SuperCache.Config.set_config(:replication_mode, :raft)
      :persistent_term.erase({Topology, :status})

      on_exit(fn ->
        SuperCache.Config.set_config(:replication_mode, previous_mode)
        :persistent_term.erase({Topology, :status})
      end)

      pid = Process.whereis(Manager)
      Process.exit(pid, :kill)

      assert wait_until(fn ->
               pid != Process.whereis(Manager) and
                 Topology.status() != nil
             end)

      assert Topology.status().status == :underprovisioned
    end

    test "planned primary move transfers leadership before stopping the stale group" do
      ensure_local_cache!()
      fake = :aaa_planned@host
      previous_mode = SuperCache.Config.get_config(:replication_mode, :async)
      previous_state = :sys.get_state(Manager)
      started_key = {RaftSystem, :started}
      previous_started = :persistent_term.get(started_key, false)

      on_exit(fn ->
        :sys.replace_state(Manager, fn _state -> previous_state end)
        SuperCache.Config.set_config(:replication_mode, previous_mode)
        :persistent_term.put(started_key, previous_started)
      end)

      SuperCache.Config.set_config(:replication_mode, :raft)
      :persistent_term.put(started_key, true)
      :persistent_term.put({Group, :groups}, [0])
      plant_map(%{0 => {node(), []}})

      :sys.replace_state(Manager, fn state ->
        %{state | nodes: Enum.uniq([fake | state.nodes])}
      end)

      with_raft_fake(
        fn ->
          Manager.node_up(node())

          assert wait_until(fn -> 0 not in Group.tracked() end)

          assert Enum.any?(
                   RaftAdapterFake.trace(),
                   &match?({:find_leader, _}, &1)
                 )
        end,
        find_leader: [{:ok, {Group.name(0), fake}}]
      )
    end
  end

  # ── NodeMonitor ──────────────────────────────────────────────────────────────

  describe "NodeMonitor" do
    test "kernel-shaped nodeup/nodedown messages are accepted" do
      send(NodeMonitor, {:nodeup, :nm_fake@host, []})
      send(NodeMonitor, {:nodedown, :nm_fake@host, []})
      Process.sleep(20)
      assert Process.whereis(NodeMonitor)
    end

    test "stale refresh refs are ignored" do
      send(NodeMonitor, {:refresh, make_ref()})
      Process.sleep(10)
      assert Process.whereis(NodeMonitor)
    end

    test "unknown calls return an error tuple" do
      assert {:error, :unknown_call} = GenServer.call(NodeMonitor, :junk_call)
    end

    test "reconfigure/1 swaps the watched set and announces diffs" do
      assert :ok = NodeMonitor.reconfigure(nodes: [:nm_a@host, :nm_b@host])
      assert :ok = NodeMonitor.reconfigure(nodes: [])

      # Restore the default source so other tests are unaffected.
      assert :ok = NodeMonitor.reconfigure([])
      Process.sleep(20)
    end

    test "start_link/1 rejects invalid opts eagerly" do
      assert_raise ArgumentError, fn ->
        NodeMonitor.start_link(nodes: :not_a_list)
      end

      assert_raise ArgumentError, fn ->
        NodeMonitor.start_link(nodes_mfa: :garbage)
      end
    end
  end

  # ── Metrics-driven Stats ─────────────────────────────────────────────────────

  describe "Stats" do
    setup do
      ensure_local_cache!()
      # Seed api metrics so api/0 has data to report.
      for op <- [:put, :get] do
        Metrics.increment({:api, op}, :calls)
        Metrics.push_latency({:api_latency_us, op}, 42)
      end

      Metrics.increment(:tpc, :committed)
      WAL.commit(Partition.get_partition_order(:stats_seed), [{:put, {:stats_seed, 1}}])

      :ok
    end

    test "api/0 reports per-op counters and latency stats" do
      stats = Stats.api()
      assert is_map(stats)

      put_stats = stats.put
      assert put_stats.calls >= 1
      assert Map.has_key?(put_stats, :avg_us)
    end

    test "cluster/0 returns the overview map in local mode" do
      overview = Stats.cluster()

      assert overview.node_count >= 1
      assert overview.num_partitions == Partition.get_num_partition()
      assert is_integer(overview.total_records)
      assert length(overview.partitions) == Partition.get_num_partition()
    end

    test "partitions/0 describes role and counts per partition" do
      [first | _] = Stats.partitions()

      assert %{idx: _, table: table, primary: primary, replicas: _, role: role} = first
      assert primary == node()
      assert role == :primary
      assert is_atom(table)
    end

    test "primary_partitions/0 and replica_partitions/0 filter by role" do
      primaries = Stats.primary_partitions()
      assert primaries != []
      assert Enum.all?(primaries, &(&1.role == :primary))

      replicas = Stats.replica_partitions()
      assert Enum.all?(replicas, &(&1.role == :replica))
    end

    test "node_partitions/1 aggregates for any node name" do
      mine = Stats.node_partitions(node())
      assert is_map(mine)

      # A fabricated node simply has nothing local.
      other = Stats.node_partitions(:fabricated@host)
      assert is_map(other)
    end

    test "three_phase_commit/0 reports tpc counters" do
      report = Stats.three_phase_commit()
      assert is_map(report)
    end

    test "record/2 increments calls/errors and stores latency" do
      before_calls = get_in(Metrics.get_all({:api, :recorded_op}), [:calls]) || 0

      :ok = Stats.record(:recorded_op, %{latency_us: 11, error: false})
      :ok = Stats.record(:recorded_op, %{latency_us: 22, error: true})

      counts = Metrics.get_all({:api, :recorded_op})
      assert counts.calls == before_calls + 2
      assert counts.errors == 1

      Process.sleep(50)
      samples = Metrics.get_latency_samples({:api_latency_us, :recorded_op})
      assert 22 in samples
      assert 11 in samples
    end

    test "record_tpc/2 handles all event shapes" do
      assert :ok = Stats.record_tpc(:committed, latency_us: 5)
      assert :ok = Stats.record_tpc(:aborted, phase: :prepare)
      assert :ok = Stats.record_tpc(:aborted, [])
      assert is_integer(Stats.record_tpc(:recovered_committed, []))
      assert Metrics.get_all(:tpc)[:recovered_committed] != nil
      assert is_integer(Stats.record_tpc(:recovered_aborted, []))
      assert :ok = Stats.record_tpc(:whatever_unknown, [])
    end

    test "print/1 renders maps and lists without crashing" do
      assert :ok = Stats.print(%{a: 1, b: %{c: 2}})
      assert :ok = Stats.print([%{idx: 0}, %{idx: 1}])
      assert :ok = Stats.print(%{})
    end
  end

  # ── HealthMonitor ────────────────────────────────────────────────────────────

  describe "HealthMonitor" do
    setup do
      ensure_local_cache!()
      :ok
    end

    setup do
      :ets.delete_all_objects(HealthMonitor.HealthData)
      :ok
    end

    test "force_check/0 refreshes data readable via node_health/1" do
      assert :ok = HealthMonitor.force_check()

      node_report = HealthMonitor.node_health(node())
      assert node_report.node == node()
      assert %{} = node_report.checks.connectivity
    end

    test ":health_check message triggers a cycle without crashing" do
      send(HealthMonitor, :health_check)
      Process.sleep(100)

      assert Process.alive?(Process.whereis(HealthMonitor))
      assert HealthMonitor.node_health(node()).checks.connectivity.status != nil
    end

    test "stray messages are swallowed" do
      send(HealthMonitor, :garbage)
      Process.sleep(10)
      assert Process.alive?(Process.whereis(HealthMonitor))
    end

    test "node_health/1 derives degraded status from slow connectivity" do
      :ets.insert(
        HealthMonitor.HealthData,
        {{node(), :connectivity}, %{status: :degraded, latency_ms: 999, timestamp: 123}}
      )

      report = HealthMonitor.node_health(node())
      assert report.status == :degraded
      assert report.latency_ms == 999
    end

    test "node_health/1 derives unhealthy when replication fails" do
      :ets.insert(
        HealthMonitor.HealthData,
        {{node(), :connectivity}, %{status: :pass, latency_ms: 1, timestamp: 123}}
      )

      :ets.insert(
        HealthMonitor.HealthData,
        {{node(), :replication}, %{status: :fail, timestamp: 123}}
      )

      assert HealthMonitor.node_health(node()).status == :unhealthy
    end

    test "unknown checks default to unknown status" do
      report = HealthMonitor.node_health(node())
      assert report.checks.error_rate.status == :unknown
      assert report.last_check == 0 or is_integer(report.last_check)
    end

    test "replication_lag/0..1 handles single-node (no replicas)" do
      result = HealthMonitor.replication_lag(0)
      assert result.replicas == []
    end

    test "partition_balance/0 works locally" do
      balance = HealthMonitor.partition_balance()
      num = Partition.get_num_partition()

      assert balance.partition_count == num
      assert length(balance.partitions) == num
      assert is_number(balance.total_records)

      assert is_float(balance.avg_records_per_partition) or
               is_integer(balance.avg_records_per_partition)
    end

    test "cluster_health/0 includes this node even without peers" do
      health = HealthMonitor.cluster_health()
      assert Enum.any?(health.nodes, &(&1.node == node()))
    end
  end

  # ── ThreePhaseCommit ─────────────────────────────────────────────────────────

  describe "ThreePhaseCommit" do
    setup do
      ensure_local_cache!()
      :ok
    end

    setup do
      :ets.delete_all_objects(SuperCache.Cluster.TxnRegistry)
      :ok
    end

    test "commit with no replicas applies locally and returns :ok" do
      partition = Partition.get_partition_by_idx(2)
      Storage.delete_all(partition)

      assert :ok = ThreePhaseCommit.commit(2, [{:put, {:tpc_local, "v"}}])
      assert [{:tpc_local, "v"}] == Storage.get(:tpc_local, partition)
    end

    test "commit with no replicas and invalid ops list returns error" do
      assert {:error, _} = ThreePhaseCommit.commit(2, :not_a_list)
    end

    test "commit with unreachable replicas fails fast in prepare" do
      plant_map(%{3 => {node(), [:tpc_fake@host]}})

      assert {:error, {:prepare_timeout, _}} =
               ThreePhaseCommit.commit(3, [{:put, {:tpc_remote, "v"}}])

      # Registry entry was removed on abort.
      assert TxnRegistry.count() in [:undefined, 0]
    end

    test "handle_prepare votes yes for valid ops and registers them" do
      assert :vote_yes = ThreePhaseCommit.handle_prepare("txn-yes", 1, [{:put, {:a, 1}}])
      entries = TxnRegistry.list_all()
      assert Enum.any?(entries, fn {id, _} -> id == "txn-yes" end)
    end

    test "handle_prepare votes no for invalid ops" do
      assert {:vote_no, :ops_must_be_list} =
               ThreePhaseCommit.handle_prepare("txn-bad", 1, :oops)

      assert {:vote_no, {:invalid_op, _}} =
               ThreePhaseCommit.handle_prepare("txn-bad2", 1, [{:put, :not_a_tuple}])

      assert {:vote_no, {:invalid_op, _}} =
               ThreePhaseCommit.handle_prepare("txn-bad3", 1, [{:delete_all, :bad_arg}])
    end

    test "participant lifecycle prepare → pre_commit → commit applies ops" do
      partition = Partition.get_partition_by_idx(1)
      Storage.delete_all(partition)

      assert :vote_yes = ThreePhaseCommit.handle_prepare("txn-full", 1, [{:put, {:tpc_p, 9}}])
      assert :ack_pre_commit = ThreePhaseCommit.handle_pre_commit("txn-full")
      assert :ack_commit = ThreePhaseCommit.handle_commit("txn-full", 1, [])
      assert [{:tpc_p, 9}] == Storage.get(:tpc_p, partition)
      refute Enum.any?(TxnRegistry.list_all(), fn {id, _} -> id == "txn-full" end)
    end

    test "handle_commit falls back to provided ops when registry entry is gone" do
      partition = Partition.get_partition_by_idx(1)
      Storage.delete_all(partition)

      assert :ack_commit =
               ThreePhaseCommit.handle_commit("txn-missing", 1, [{:put, {:tpc_fb, 8}}])

      assert [{:tpc_fb, 8}] == Storage.get(:tpc_fb, partition)
    end

    test "handle_abort removes the registry entry" do
      ThreePhaseCommit.handle_prepare("txn-abort", 0, [{:delete_all, nil}])
      assert :ack_abort = ThreePhaseCommit.handle_abort("txn-abort")
      refute Enum.any?(TxnRegistry.list_all(), fn {id, _} -> id == "txn-abort" end)
    end

    test "recover/0 commits pre_committed and drops prepared txns" do
      partition = Partition.get_partition_by_idx(0)
      Storage.delete_all(partition)

      now = System.monotonic_time(:millisecond)

      :ets.insert(SuperCache.Cluster.TxnRegistry, [
        {"rec-pre",
         %{
           txn_id: "rec-pre",
           partition_idx: 0,
           ops: [{:put, {:tpc_rec, "applied"}}],
           replicas: [],
           state: :pre_committed,
           inserted_at: now
         }},
        {"rec-prep",
         %{
           txn_id: "rec-prep",
           partition_idx: 0,
           ops: [],
           replicas: [],
           state: :prepared,
           inserted_at: now
         }}
      ])

      assert :ok = ThreePhaseCommit.recover()

      assert [{:tpc_rec, "applied"}] == Storage.get(:tpc_rec, partition)
      assert TxnRegistry.count() in [:undefined, 0]
    end

    test "recover/0 removes entries in unknown states" do
      :ets.insert(SuperCache.Cluster.TxnRegistry, {
        "rec-weird",
        %{txn_id: "rec-weird", partition_idx: 0, ops: [], replicas: [], state: :bogus}
      })

      assert :ok = ThreePhaseCommit.recover()
      refute Enum.any?(TxnRegistry.list_all(), fn {id, _} -> id == "rec-weird" end)
    end
  end

  # ── Replicator ───────────────────────────────────────────────────────────────

  describe "Replicator" do
    setup do
      ensure_local_cache!()
      :ok
    end

    test "replicate/2 is a fast :ok with no replicas" do
      assert :ok = Replicator.replicate(0, :put, {:r, 1})
    end

    test "sync replicate to unreachable replicas fails quorum" do
      plant_map(%{1 => {node(), [:rep_fake1@host, :rep_fake2@host]}})
      original_mode = SuperCache.Config.get_config(:replication_mode)

      before = Metrics.get_all(:replication)

      try do
        SuperCache.Config.set_config(:replication_mode, :sync)
        assert {:error, :quorum_not_reached} = Replicator.replicate(1, :put, {:r, 2})

        after_counts = Metrics.get_all(:replication)
        assert Map.get(after_counts, :sync_failures, 0) == Map.get(before, :sync_failures, 0) + 1
        assert Stats.reliability().sync_failures >= Map.get(after_counts, :sync_failures, 0)
      after
        if original_mode, do: SuperCache.Config.set_config(:replication_mode, original_mode)
      end
    end

    test "strong replicate routes through WAL commit" do
      plant_map(%{1 => {node(), [:rep_fake3@host]}})
      original_mode = SuperCache.Config.get_config(:replication_mode)

      try do
        SuperCache.Config.set_config(:replication_mode, :strong)
        Application.put_env(:super_cache, :wal, majority_timeout: 80)

        before = Metrics.get_all(:replication)
        assert {:error, :majority_timeout} = Replicator.replicate(1, :put, {:r, 3})
        after_counts = Metrics.get_all(:replication)

        assert Map.get(after_counts, :strong_failures, 0) ==
                 Map.get(before, :strong_failures, 0) + 1
      after
        Application.delete_env(:super_cache, :wal)

        if original_mode, do: SuperCache.Config.set_config(:replication_mode, original_mode)
      end
    end

    test "apply_op/3 applies each operation kind locally" do
      partition = Partition.get_partition_by_idx(0)
      Storage.delete_all(partition)

      :ok = Replicator.apply_op(0, :put, {:rop, 1})
      :ok = Replicator.apply_op(0, :put, [{:rop2, 2}])
      :ok = Replicator.apply_op(0, :delete_match, {:rop2, :_})
      :ok = Replicator.apply_op(0, :delete, :rop)
      :ok = Replicator.apply_op(0, :delete_all, nil)

      assert [] == Storage.get(:rop, partition)
    end

    test "apply_op/3 raises on unknown partition or op" do
      assert_raise ArgumentError, fn -> Replicator.apply_op(99_999, :put, {:x, 1}) end
      assert_raise ArgumentError, fn -> Replicator.apply_op(0, :explode, :boom) end
    end

    test "apply_op_batch/3 applies batches and validates input" do
      partition = Partition.get_partition_by_idx(0)
      Storage.delete_all(partition)

      :ok = Replicator.apply_op_batch(0, :put, [{:rb1, 1}, {:rb2, 2}])
      assert Enum.count_until(Storage.get_by_match_object({:_, :_}, partition), 3) == 2

      assert_raise ArgumentError, fn -> Replicator.apply_op_batch(0, :nope, [1]) end
      assert_raise ArgumentError, fn -> Replicator.apply_op_batch(99_999, :put, [{:x, 1}]) end
    end

    test "replicate_batch/3 reports incomplete replication to dead replicas" do
      plant_map(%{2 => {node(), [:batch_fake@host]}})

      assert {:error, {:replication_incomplete, 1}} =
               Replicator.replicate_batch(2, :put, [{:bb, 1}])
    end

    test "replicate_batch/3 is :ok with no replicas" do
      assert :ok = Replicator.replicate_batch(2, :put, [{:bb, 1}])
    end

    test "push_partition/2 reports failed batches to unreachable targets" do
      partition = Partition.get_partition_by_idx(0)
      Storage.put({:push_me, 1}, partition)

      assert {:error, {:push_failed, 1, 1}} = Replicator.push_partition(0, :push_fake@host)

      Storage.delete(:push_me, partition)
    end

    test "push_partition/2 returns :ok for an empty partition" do
      partition = Partition.get_partition_by_idx(3)
      Storage.delete_all(partition)

      assert :ok = Replicator.push_partition(3, :push_fake2@host)
    end

    test "push_partition/2 streams more than one batch with an exact count" do
      idx = 3
      partition = Partition.get_partition_by_idx(idx)
      Storage.delete_all(partition)

      records = for i <- 1..(Replicator.__batch_size__() + 1), do: {{:stream, i}, i}
      Storage.put(records, partition)

      try do
        assert :ok = Replicator.push_partition(idx, node())

        assert length(Storage.get_by_match_object({{:stream, :_}, :_}, partition)) ==
                 length(records)
      after
        Storage.delete_all(partition)
      end
    end
  end

  # ── DistributedStore & DistributedHelpers (single-node distributed mode) ─────

  describe "DistributedStore / DistributedHelpers" do
    test "route_put/route_delete route by the record key; local_* read by namespace" do
      ensure_local_cache!()
      namespace = "ds_ns"
      ets_key = {:ds, namespace, :k}

      assert DistributedStore.route_put(ets_key, "v") == true

      # Writes resolve their partition from the record key (Router semantics)…
      routed_partition = Partition.get_partition(ets_key)
      assert [{^ets_key, "v"}] = Storage.get(ets_key, routed_partition)

      # …while local_* helpers resolve from the namespace argument.
      local_partition = Partition.get_partition(namespace)
      assert is_atom(local_partition)

      assert :ok = DistributedStore.route_delete(ets_key, namespace)
      assert [] = Storage.get(ets_key, routed_partition)
    end

    test "route_delete_match/2 deletes scoped records" do
      ensure_local_cache!()
      namespace = "ds_dm"

      DistributedStore.route_put({{:dm, namespace, 1}, "a"}, namespace)
      DistributedStore.route_put({{:dm, namespace, 2}, "b"}, namespace)

      assert :ok = DistributedStore.route_delete_match(namespace, {{:dm, namespace, :_}, :_})
      assert [] == DistributedStore.local_match(namespace, {{:dm, namespace, :_}, :_})
    end

    @tag :ds_ins
    test "local_insert_new/2 and local_take/2 behave atomically" do
      ensure_local_cache!()
      namespace = "ds_ins"

      assert DistributedStore.local_insert_new({{:dsi, namespace}, 1}, namespace) == true
      assert DistributedStore.local_insert_new({{:dsi, namespace}, 1}, namespace) == false

      assert [{{:dsi, ^namespace}, 1}] = DistributedStore.local_take({:dsi, namespace}, namespace)
      assert [] == DistributedStore.local_take({:dsi, namespace}, namespace)
    end

    test "route_read escalates to primary when the local node has no replica" do
      ensure_local_cache!()

      # Plant a topology where another (unreachable) node owns partition 0.
      plant_map(%{0 => {:owner_fake@host, []}})

      # With read_mode: :local but no local replica, DistributedHelpers must
      # escalate to the primary — which fails fast via erpc. With no local
      # replica to fall back to, the failure is reported as the documented
      # distributed exception rather than an empty result.
      assert_raise SuperCache.Cluster.Error, fn ->
        DistributedHelpers.route_read(
          SuperCache.ClusterLocalTest.KVProbe,
          :probe_value,
          ["k"],
          0,
          read_mode: :local
        )
      end
    end

    test "has_partition?/1 reflects the planted topology" do
      plant_map(%{0 => {node(), [:x@host]}, 1 => {:other@host, [:y@host]}})

      assert DistributedHelpers.has_partition?(0) == true
      assert DistributedHelpers.has_partition?(1) == false
    end

    test "apply_write in raft mode surfaces submit failures as distributed errors" do
      ensure_local_cache!()
      partition = Partition.get_partition_by_idx(0)

      with_mode(:raft, fn ->
        with_raft_fake(fn ->
          assert {:error, %SuperCache.Cluster.Error{}} =
                   DistributedHelpers.apply_write(0, partition, [{:put, {:dhk, 1}}])
        end)
      end)
    end

    test "apply_write in raft mode transforms increments for the state machine" do
      ensure_local_cache!()
      partition = Partition.get_partition_by_idx(0)

      with_mode(:raft, fn ->
        with_raft_fake(
          fn ->
            assert :ok =
                     DistributedHelpers.apply_write(0, partition, [
                       {:increment, :dhk_inc, 10, 2}
                     ])

            assert Enum.any?(
                     RaftAdapterFake.trace(),
                     &match?(
                       {:process_command, [_, {:batch, [{:increment, {:dhk_inc, 10, 2}}]}, _]},
                       &1
                     )
                   )
          end,
          process_command: [{:ok, :ok, :leader}]
        )
      end)
    end

    test "apply_write in async mode applies increments locally and replicates the new value" do
      ensure_local_cache!()
      partition = Partition.get_partition_by_idx(0)
      plant_map(%{0 => {node(), []}})

      with_mode(:async, fn ->
        assert :ok =
                 DistributedHelpers.apply_write(0, partition, [
                   {:increment, :dhk_counter, 0, 5},
                   {:increment, :dhk_counter, 0, 3}
                 ])
      end)

      assert [{:dhk_counter, 8}] == Storage.get(:dhk_counter, partition)
    end
  end

  # ── Router write failure propagation ─────────────────────────────────────────

  describe "Router write failure propagation" do
    setup do
      ensure_local_cache!()
      :ok
    end

    test "local write succeeds and reports success" do
      key = :"router_local_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), []}})

      assert true == Router.route_put!({key, 1})
    end

    test "local sync quorum failure raises the documented error" do
      key = :"router_quorum_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), [:router_dead_replica@host]}})
      original = SuperCache.Config.get_config(:replication_mode)

      try do
        SuperCache.Config.set_config(:replication_mode, :sync)

        assert_raise SuperCache.Cluster.Error, fn ->
          Router.route_put!({key, 1})
        end
      after
        if original, do: SuperCache.Config.set_config(:replication_mode, original)
      end
    end

    test "forwarded write failure raises the documented error" do
      key = :"router_forward_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {:router_forward_dead@host, []}})

      assert_raise SuperCache.Cluster.Error, fn ->
        Router.route_put!({key, 1})
      end
    end

    test "primary read falls back to a local replica when the primary is down" do
      key = :"router_read_fallback_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {:router_read_dead@host, [node()]}})

      Storage.put({key, :local_value}, Partition.get_partition_by_idx(order))

      assert [{^key, :local_value}] =
               Router.route_get!({key, nil}, read_mode: :primary)
    end

    test "primary read fails when the primary is down and no local replica exists" do
      key = :"router_read_fail_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {:router_read_dead@host, []}})

      assert_raise SuperCache.Cluster.Error, fn ->
        Router.route_get!({key, nil}, read_mode: :primary)
      end
    end

    test "quorum read falls back to the primary result when no majority forms" do
      key = :"router_quorum_fallback_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), [:router_q_dead_a@host, :router_q_dead_b@host]}})

      Storage.put({key, :primary_value}, Partition.get_partition_by_idx(order))

      assert [{^key, :primary_value}] =
               Router.route_get!({key, nil}, read_mode: :quorum)
    end

    test "quorum read fails when neither a majority nor a local copy is available" do
      key = :"router_quorum_fail_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)

      plant_map(%{
        order => {:router_q_dead_primary@host, [:router_q_dead_replica@host]}
      })

      assert_raise SuperCache.Cluster.Error, fn ->
        Router.route_get!({key, nil}, read_mode: :quorum)
      end
    end

    test "quorum read falls back to the local copy when the primary result is missing" do
      key = :"router_q_local_fallback_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)

      plant_map(%{
        order => {:router_q_fb_primary@host, [:router_q_fb_dead@host, node()]}
      })

      Storage.put({key, :local_value}, Partition.get_partition_by_idx(order))

      assert [{^key, :local_value}] =
               Router.route_get!({key, nil}, read_mode: :quorum)
    end

    test "strong put, batch, delete, delete_all, and delete_match surface WAL backpressure" do
      key = :"router_strong_bp_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), [:router_strong_dead@host]}})

      with_mode(:strong, fn ->
        with_wal_backpressure(fn ->
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_put!({key, 1}) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_put_batch!([{key, 2}]) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete!({key, 1}) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete_all() end

          assert_raise SuperCache.Cluster.Error, fn ->
            Router.route_delete_match!(:_, {key, :_})
          end
        end)
      end)
    end

    test "sync batch, delete, delete_all, and delete_match surface quorum failures" do
      key = :"router_sync_err_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), [:router_sync_dead@host, :router_sync_dead2@host]}})

      with_mode(:sync, fn ->
        assert_raise SuperCache.Cluster.Error, fn -> Router.route_put_batch!([{key, 2}]) end
        assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete!({key, 1}) end
        assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete_all() end

        assert_raise SuperCache.Cluster.Error, fn ->
          Router.route_delete_match!(:_, {key, :_})
        end
      end)
    end

    test "async batch replication failure is swallowed as :ok" do
      key = :"router_async_bp_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), [:router_async_dead@host]}})

      with_mode(:async, fn ->
        assert :ok = Router.route_put_batch!([{key, 2}])
      end)
    end

    test "raft put, batch, and deletes surface submit failures" do
      key = :"router_raft_err_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {node(), []}})

      with_mode(:raft, fn ->
        with_raft_fake(fn ->
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_put!({key, 1}) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_put_batch!([{key, 2}]) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete!({key, 1}) end
          assert_raise SuperCache.Cluster.Error, fn -> Router.route_delete_all() end

          assert_raise SuperCache.Cluster.Error, fn ->
            Router.route_delete_match!(:_, {key, :_})
          end
        end)
      end)
    end

    test "forwarded raft write to a dead primary raises with the raft erpc budget" do
      key = :"router_raft_fwd_#{System.unique_integer([:positive])}"
      order = Partition.get_partition_order(key)
      plant_map(%{order => {:router_raft_fwd_dead@host, []}})

      with_mode(:raft, fn ->
        assert_raise SuperCache.Cluster.Error, fn -> Router.route_put!({key, 1}) end
      end)
    end
  end

  defp with_mode(mode, fun) do
    original = SuperCache.Config.get_config(:replication_mode)

    try do
      SuperCache.Config.set_config(:replication_mode, mode)
      fun.()
    after
      if original, do: SuperCache.Config.set_config(:replication_mode, original)
    end
  end

  defp wait_until(fun, tries \\ 100)

  defp wait_until(_fun, 0), do: false

  defp wait_until(fun, tries) do
    if fun.(), do: true, else: Process.sleep(25) && wait_until(fun, tries - 1)
  end

  defp with_raft_fake(
         fun,
         responses \\ [process_command: [{:error, {:command_append, :no_leader}}]]
       ) do
    previous = Application.get_env(:super_cache, :raft_adapter)
    Application.put_env(:super_cache, :raft_adapter, RaftAdapterFake)

    :ok = RaftAdapterFake.install(responses)

    try do
      fun.()
    after
      RaftAdapterFake.uninstall()

      case previous do
        nil -> Application.delete_env(:super_cache, :raft_adapter)
        value -> Application.put_env(:super_cache, :raft_adapter, value)
      end
    end
  end

  defp with_wal_backpressure(fun) do
    Application.put_env(:super_cache, :wal, max_pending: 0)

    try do
      fun.()
    after
      Application.delete_env(:super_cache, :wal)
    end
  end

  defmodule KVProbe do
    def probe_value(_key), do: :probed
  end
end
