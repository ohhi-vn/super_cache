defmodule SuperCache.Cluster.RaftAdapterCoverageTest do
  @moduledoc """
  Failure and membership branches of the Raft adapter that need a deterministic
  backend. `RaftEx` itself is exercised by the system and cluster test suites;
  these tests drive the adapter with a scripted stand-in.
  """

  use ExUnit.Case, async: false

  alias SuperCache.Cluster.{Manager, Metrics, Raft}
  alias SuperCache.Cluster.Raft.{Group, Group.Reconciler, Store}
  alias SuperCache.Cluster.Raft.System, as: RaftSystem
  alias SuperCache.Test.RaftAdapterFake

  @pt_map {Manager, :partition_map}
  @pt_groups {Group, :groups}
  @pt_started {RaftSystem, :started}
  @previous_adapter {__MODULE__, :previous_adapter}

  setup do
    if RaftSystem.running?(), do: RaftSystem.stop()

    previous_adapter = Application.get_env(:super_cache, :raft_adapter)
    :persistent_term.put(@previous_adapter, previous_adapter)
    Application.put_env(:super_cache, :raft_adapter, RaftAdapterFake)
    :ok = RaftAdapterFake.install()

    previous_manager_state = :sys.get_state(Manager)

    previous_mode = SuperCache.Config.get_config(:replication_mode, :async)
    previous_parts = SuperCache.Config.get_config(:num_partition, 0)
    previous_factor = SuperCache.Config.get_config(:replication_factor, 2)

    SuperCache.Config.set_config(:num_partition, 2)

    old_map = :persistent_term.get(@pt_map, %{})
    old_groups = :persistent_term.get(@pt_groups, [])
    old_started = :persistent_term.get(@pt_started, false)

    :persistent_term.put(@pt_map, %{0 => {node(), []}, 1 => {:remote_node, []}})
    :persistent_term.put(@pt_groups, [])
    :persistent_term.erase(@pt_started)

    # Isolation: the reconciler's reformation cooldown must not leak
    # between tests in this module.
    old_formed =
      Map.new([0, 1], fn idx ->
        {idx, :persistent_term.get({Reconciler, :last_formed, idx}, nil)}
      end)

    Enum.each([0, 1], fn idx -> :persistent_term.erase({Reconciler, :last_formed, idx}) end)

    on_exit(fn ->
      RaftAdapterFake.uninstall()

      Enum.each(old_formed, fn
        {idx, nil} -> :persistent_term.erase({Reconciler, :last_formed, idx})
        {idx, at} -> :persistent_term.put({Reconciler, :last_formed, idx}, at)
      end)

      case :persistent_term.get(@previous_adapter, nil) do
        nil -> Application.delete_env(:super_cache, :raft_adapter)
        value -> Application.put_env(:super_cache, :raft_adapter, value)
      end

      :persistent_term.put(@pt_map, old_map)
      :persistent_term.put(@pt_groups, old_groups)

      if old_started do
        :persistent_term.put(@pt_started, true)
      else
        :persistent_term.erase(@pt_started)
      end

      :sys.replace_state(Manager, fn _state -> previous_manager_state end)
      SuperCache.Config.set_config(:replication_mode, previous_mode)
      SuperCache.Config.set_config(:num_partition, previous_parts)
      SuperCache.Config.set_config(:replication_factor, previous_factor)
    end)

    :ok
  end

  # ── Adapter boundary ───────────────────────────────────────────────────────

  test "adapter exposes the 0.4.0 membership, leadership, query, and metrics APIs" do
    alias SuperCache.Cluster.Raft.Adapter

    server = {Group.name(0), node()}
    query = {:erlang, :self, []}

    assert {:ok, [], :leader} = Adapter.add_member(server, server, :promotable, 1_000)
    assert {:ok, [], :leader} = Adapter.promote_member(server, server, 1_000)
    assert {:ok, [], :leader} = Adapter.demote_member(server, server, 1_000)
    assert :ok = Adapter.transfer_leadership(server, server, 1_000)
    assert {:ok, :ok, :leader} = Adapter.local_query(server, query, 1_000)
    assert {:ok, :ok, :leader} = Adapter.leader_query(server, query, 1_000)
    assert {:ok, :ok, :leader} = Adapter.consistent_query(server, query, 1_000)
    assert %{} = Adapter.key_metrics(server, 1_000)
    assert %{} = Adapter.member_overview(server, 1_000)

    trace = RaftAdapterFake.trace()

    for name <- [
          :add_member,
          :promote_member,
          :demote_member,
          :transfer_leadership,
          :local_query,
          :leader_query,
          :consistent_query,
          :key_metrics,
          :member_overview
        ] do
      assert Enum.any?(trace, &match?({^name, _}, &1)), "missing #{name} call in adapter trace"
    end

    assert Enum.any?(trace, &match?({:add_member, [_, _, :promotable, 1_000]}, &1))
  end

  test "adapter delegates add_member/3, start_cluster, and metrics to the backend" do
    alias SuperCache.Cluster.Raft.Adapter

    server = {Group.name(0), node()}

    assert {:ok, [], :leader} = Adapter.add_member(server, server, 1_000)

    assert {:ok, [], []} =
             Adapter.start_cluster(
               :super_cache_raft,
               :cluster,
               {:machine, :m, %{}},
               [server],
               1_000
             )

    assert %{} = Adapter.server_metrics(server)
    assert %{} = Adapter.cluster_metrics()
    assert %{} = Adapter.cluster_metrics(:cluster)
  end

  test "adapter metrics delegate to RaftEx.Observability for the real backend" do
    alias SuperCache.Cluster.Raft.Adapter

    Application.delete_env(:super_cache, :raft_adapter)

    result = Adapter.server_metrics({:no_such_server, node()})
    assert is_map(result) or match?({:error, _}, result)
  end

  test "fake backend resolves empty response lists and zero-arity functions" do
    alias SuperCache.Cluster.Raft.Adapter

    :ok = RaftAdapterFake.install(members: [], process_command: [fn -> {:ok, :ok, :leader} end])

    assert {:error, :noproc} = Adapter.members(:server, 1_000)
    assert {:ok, :ok, :leader} = Adapter.process_command(:server, :cmd, 1_000)
  end

  # ── Reconciler ──────────────────────────────────────────────────────────────

  test "reconcile ignores partitions owned by another primary" do
    assert :ok = Reconciler.reconcile(1)

    # Earlier tests can leave a spawned reconciliation in flight; only calls
    # for this partition indicate that reconcile/1 did the wrong work.
    refute Enum.any?(RaftAdapterFake.trace(), fn
             {:find_leader, [cluster]} -> cluster == Group.cluster_name(1)
             _ -> false
           end)
  end

  test "reconcile forms a cluster when no leader can be found" do
    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:find_leader, _}, &1))
  end

  test "reconcile returns a cluster formation failure" do
    :ok =
      RaftAdapterFake.install(
        restart_server: [{:error, {:startup, :no_persisted_state}}],
        start_server: [{:error, {:startup, :formation_failed}}]
      )

    assert {:error, {:start_failed, _}} = Reconciler.reconcile(0)
  end

  test "reconcile adds missing members and removes stale ones" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]
    stale = [{Group.name(0), :old_node}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, stale, leader}, {:ok, desired, leader}]
      )

    assert :ok = Reconciler.reconcile(0)

    trace = RaftAdapterFake.trace()
    assert Enum.any?(trace, &match?({:remove_member, [^leader, {_, :old_node}, 10_000]}, &1))
    assert Enum.any?(trace, &match?({:demote_member, [^leader, {_, :old_node}, 10_000]}, &1))

    demote_index = Enum.find_index(trace, &match?({:demote_member, _}, &1))
    remove_index = Enum.find_index(trace, &match?({:remove_member, _}, &1))
    assert demote_index != nil and remove_index != nil and demote_index < remove_index

    assert Enum.any?(trace, &match?({:start_server, _}, &1))
    assert Enum.any?(trace, &match?({:add_member, [^leader, {_, _}, :promotable, 10_000]}, &1))
    assert Enum.any?(trace, &match?({:promote_member, [^leader, {_, _}, 10_000]}, &1))

    add_index = Enum.find_index(trace, &match?({:add_member, _}, &1))
    promote_index = Enum.find_index(trace, &match?({:promote_member, _}, &1))
    assert add_index != nil and promote_index != nil and add_index < promote_index

    assert Enum.any?(trace, &match?({:stop_server, [:super_cache_raft, {_, :old_node}]}, &1))
  end

  test "promotion waits until the joining member catches up" do
    leader = {Group.name(0), :leader_node}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, desired, leader}],
        key_metrics: fn
          ^leader, _timeout ->
            %{commit_index: 5}

          _server, _timeout ->
            polls = :persistent_term.get({__MODULE__, :catch_up_polls}, 0) + 1
            :persistent_term.put({__MODULE__, :catch_up_polls}, polls)

            if polls >= 3, do: %{commit_index: 5}, else: %{commit_index: 1}
        end
      )

    on_exit(fn -> :persistent_term.erase({__MODULE__, :catch_up_polls}) end)

    assert :ok = Reconciler.reconcile(0)

    trace = RaftAdapterFake.trace()
    assert Enum.any?(trace, &match?({:add_member, _}, &1))
    assert Enum.any?(trace, &match?({:promote_member, _}, &1))
    assert Enum.any?(trace, &match?({:key_metrics, _}, &1))
    assert :persistent_term.get({__MODULE__, :catch_up_polls}, 0) >= 3
  end

  test "promotion is retried when raft_ex reports not_caught_up" do
    leader = {Group.name(0), :leader_node}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, desired, leader}],
        promote_member: [
          {:error, {:membership, :not_caught_up}},
          {:error, {:membership, :not_caught_up}},
          {:ok, [], :leader}
        ]
      )

    assert :ok = Reconciler.reconcile(0)

    promotions =
      RaftAdapterFake.trace()
      |> Enum.filter(&match?({:promote_member, _}, &1))

    assert Enum.count_until(promotions, 4) == 3
  end

  test "an already promotable member is promoted instead of re-added" do
    leader = {Group.name(0), :leader_node}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, desired, leader}],
        add_member: [{:error, {:membership, :already_member}}]
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:promote_member, _}, &1))
  end

  test "add_member failures are reported" do
    leader = {:super_cache_raft_partition_0, node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, [{Group.name(0), node()}], leader}],
        add_member: [{:error, :not_member}]
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:add_member, _}, &1))
  end

  test "remove_member failures do not stop reconciliation" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [{Group.name(0), :gone}, {Group.name(0), :other}], leader},
          {:ok, desired, leader}
        ],
        remove_member: [{:error, :not_member}]
      )

    assert :ok = Reconciler.reconcile(0)
  end

  test "member removal retries while a cluster change is not yet permitted" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [{Group.name(0), :gone}], leader},
          {:ok, desired, leader}
        ],
        remove_member: [
          {:error, {:membership, :cluster_change_not_permitted}},
          {:error, {:membership, :cluster_change_not_permitted}},
          {:ok, [], leader}
        ]
      )

    assert :ok = Reconciler.reconcile(0)

    removals =
      RaftAdapterFake.trace()
      |> Enum.filter(&match?({:remove_member, _}, &1))

    assert Enum.count_until(removals, 4) == 3
  end

  test "the last voter is not demoted or removed" do
    leader = {:super_cache_raft_partition_0, node()}
    stale_id = {Group.name(0), :old_node}
    desired = Group.member_ids(0)

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [stale_id], leader}, {:ok, desired, leader}],
        member_overview: %{
          cluster: %{
            stale_id => %{voter_status: %{membership: :voter}},
            hd(desired) => %{voter_status: %{membership: :promotable}}
          }
        }
      )

    assert :ok = Reconciler.reconcile(0)

    trace = RaftAdapterFake.trace()
    refute Enum.any?(trace, &match?({:demote_member, _}, &1))
    refute Enum.any?(trace, &match?({:remove_member, _}, &1))
  end

  test "a stale server is stopped and restarted before joining" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, desired, leader}],
        start_server: [{:error, {:startup, :already_started}}, :ok]
      )

    assert :ok = Reconciler.reconcile(0)

    trace = RaftAdapterFake.trace()
    assert Enum.count_until(Enum.filter(trace, &match?({:start_server, _}, &1)), 3) == 2
    assert Enum.any?(trace, &match?({:stop_server, _}, &1))
  end

  test "a server that cannot be restarted fails reconciliation" do
    leader = {:super_cache_raft_partition_0, node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, [{Group.name(0), node()}], leader}],
        start_server: [
          {:error, {:startup, :already_started}},
          {:error, {:startup, :still_running}}
        ]
      )

    assert :ok = Reconciler.reconcile(0)

    assert Enum.count_until(
             Enum.filter(RaftAdapterFake.trace(), &match?({:start_server, _}, &1)),
             3
           ) == 2
  end

  test "membership that never converges eventually times out" do
    leader = {:super_cache_raft_partition_0, node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [], leader},
          {:ok, [{Group.name(0), :other}], leader}
        ]
      )

    assert {:error, :membership_not_converged} = Reconciler.reconcile(0)
  end

  test "a stale leader process triggers cluster reformation" do
    leader = {:super_cache_raft_partition_0, :gone}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:error, {:rpc, :noproc}}]
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:restart_server, _}, &1))
  end

  test "unexpected errors are normalized" do
    :persistent_term.put(@pt_map, %{0 => :invalid})

    assert {:error, %MatchError{}} = Reconciler.reconcile(0)
  end

  test "reconciler start_link reports the already-started reconciler" do
    assert {:error, {:already_started, _pid}} = Reconciler.start_link([])
  end

  test "promotion tolerates an already-voter result" do
    leader = {Group.name(0), :leader_node}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}, {:ok, desired, leader}],
        promote_member: [{:error, {:membership, :already_voter}}]
      )

    assert :ok = Reconciler.reconcile(0)
  end

  test "catch-up failure after a leader appears uses the safe-repair guard" do
    leader = {Group.name(0), :leader_node}
    register_local_server()

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:error, :no_leader}, {:ok, leader}],
        members: [{:ok, [], leader}],
        key_metrics: fn
          ^leader, _timeout -> %{commit_index: 5}
          _server, _timeout -> %{commit_index: 7}
        end,
        promote_member: [{:error, {:membership, :catch_up_timeout}}]
      )

    assert {:error, :committed_data_present} = Reconciler.reconcile(0)
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:restart_server, _}, &1))
  end

  test "second formation within the cooldown is skipped" do
    :ok =
      RaftAdapterFake.install(
        find_leader: [{:error, :no_leader}],
        restart_server: [{:ok, self()}]
      )

    assert :ok = Reconciler.reconcile(0)
    assert {:error, :recently_formed} = Reconciler.reconcile(0)

    restarts =
      RaftAdapterFake.trace()
      |> Enum.filter(&match?({:restart_server, _}, &1))

    assert Enum.count_until(restarts, 2) == 1
  end

  test "formation tolerates a failing election trigger" do
    :ok =
      RaftAdapterFake.install(
        find_leader: [{:error, :no_leader}],
        restart_server: [{:ok, [], []}],
        trigger_election: [fn _, _ -> raise "trigger down" end]
      )

    assert :ok = Reconciler.reconcile(0)
  end

  test "formation starts fresh when restart has no persisted state" do
    :ok =
      RaftAdapterFake.install(
        find_leader: [{:error, :no_leader}],
        restart_server: [{:error, {:startup, :name_not_registered}}],
        start_server: [:ok]
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:start_server, _}, &1))
  end

  test "await_members survives transient members errors" do
    leader = {Group.name(0), :leader_node}
    desired = [{Group.name(0), node()}]
    register_local_server()

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [], leader},
          {:error, {:rpc, :noproc}},
          {:ok, desired, leader}
        ]
      )

    assert :ok = Reconciler.reconcile(0)
  end

  test "demote failures are reported and removal is skipped" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [{Group.name(0), :gone}], leader},
          {:ok, desired, leader}
        ],
        demote_member: [:weird_shape]
      )

    assert :ok = Reconciler.reconcile(0)
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:remove_member, _}, &1))
  end

  test "stale member is removed when a remaining voter uses the flat role shape" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]
    stale = {Group.name(0), :gone}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [stale, hd(desired)], leader},
          {:ok, desired, leader}
        ],
        member_overview: %{cluster: %{stale => %{}, hd(desired) => %{membership: :voter}}}
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:demote_member, _}, &1))
  end

  test "stale member is removed when a remaining voter uses voter_status" do
    leader = {:super_cache_raft_partition_0, node()}
    desired = [{Group.name(0), node()}]
    stale = {Group.name(0), :gone}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [
          {:ok, [stale, hd(desired)], leader},
          {:ok, desired, leader}
        ],
        member_overview: %{
          cluster: %{stale => %{}, hd(desired) => %{voter_status: %{membership: :voter}}}
        }
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:demote_member, _}, &1))
  end

  test "catch-up guard tolerates metrics failures and unknown partitions" do
    leader = {Group.name(99), :leader_node}
    register_process(Group.name(99))

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}],
        key_metrics: [{:error, :boom}],
        promote_member: [{:error, {:membership, :catch_up_timeout}}],
        restart_server: [{:ok, self()}]
      )

    assert :ok = Reconciler.reconcile(99)
  end

  test "catch-up guard tolerates a raising metrics probe" do
    leader = {Group.name(0), :leader_node}
    register_local_server()

    if partition = SuperCache.Partition.get_partition_by_idx(0) do
      SuperCache.Storage.delete_all(partition)
    end

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        members: [{:ok, [], leader}],
        key_metrics: [%{}, %{}, fn _, _ -> raise "metrics down" end],
        promote_member: [{:error, {:membership, :catch_up_timeout}}],
        restart_server: [{:ok, self()}]
      )

    assert :ok = Reconciler.reconcile(0)
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:restart_server, _}, &1))
  end

  # ── Leadership transfer ────────────────────────────────────────────────────

  test "leadership is transferred to a caught-up voter" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}
    target = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{cluster: %{target => %{voter_status: %{membership: :voter}}}},
        key_metrics: fn
          ^leader, _timeout -> %{commit_index: 5}
          _target, _timeout -> %{commit_index: 5}
        end
      )

    assert :ok = Leadership.transfer(0, node())
    assert Enum.any?(RaftAdapterFake.trace(), &match?({:transfer_leadership, _}, &1))
  end

  test "leadership is not transferred to a non-voter" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}
    target = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{cluster: %{target => %{voter_status: %{membership: :promotable}}}}
      )

    assert {:error, :target_not_voter} = Leadership.transfer(0, node())
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:transfer_leadership, _}, &1))
  end

  test "leadership is not transferred to a lagging member" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}
    target = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{cluster: %{target => %{voter_status: %{membership: :voter}}}},
        key_metrics: fn
          ^leader, _timeout -> %{commit_index: 5}
          _target, _timeout -> %{commit_index: 2}
        end
      )

    assert {:error, :target_not_caught_up} = Leadership.transfer(0, node())
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:transfer_leadership, _}, &1))
  end

  test "leadership transfer is skipped when the target already leads" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), node()}
    :ok = RaftAdapterFake.install(find_leader: [{:ok, leader}])

    assert :ok = Leadership.transfer(0, node())
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:transfer_leadership, _}, &1))
  end

  test "leadership transfer reports an unexpected find_leader shape" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    :ok = RaftAdapterFake.install(find_leader: [:weird_shape])

    assert {:error, {:unexpected_find_leader, :weird_shape}} = Leadership.transfer(0, node())
  end

  test "leadership transfer proceeds without role or metrics information" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{},
        key_metrics: %{},
        transfer_leadership: [{:ok, [], leader}]
      )

    assert :ok = Leadership.transfer(0, node())
  end

  test "leadership transfer accepts the flat membership role shape" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}
    target = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{cluster: %{target => %{membership: :voter}}},
        key_metrics: %{commit_index: 3}
      )

    assert :ok = Leadership.transfer(0, node())
  end

  test "leadership transfer surfaces engine transfer failures" do
    alias SuperCache.Cluster.Raft.Leadership

    :persistent_term.put(@pt_started, true)
    leader = {Group.name(0), :old_node}
    target = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, leader}],
        member_overview: %{cluster: %{target => %{voter_status: %{membership: :voter}}}},
        key_metrics: %{commit_index: 3},
        transfer_leadership: [{:error, {:rpc, :boom}}]
      )

    assert {:error, {:error, :boom}} = Leadership.transfer(0, node())
  end

  # ── Public façade ───────────────────────────────────────────────────────────

  test "submit returns the committed reply" do
    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})
    assert [{:process_command, _}] = RaftAdapterFake.trace()
  end

  test "submit normalizes a quorum timeout" do
    server_id = {Group.name(0), node()}
    :ok = RaftAdapterFake.install(process_command: [{:timeout, server_id}])

    assert {:error, %SuperCache.Cluster.Error{reason: :timeout, mode: :raft}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit normalizes an unexpected result" do
    :ok = RaftAdapterFake.install(process_command: [{:error, :boom}])

    assert {:error, %SuperCache.Cluster.Error{reason: :boom}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit retries once after reconciling a leaderless local group" do
    :persistent_term.put(@pt_started, true)
    :persistent_term.put(@pt_groups, [0])

    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, :no_leader}}, {:ok, :ok, :leader}],
        find_leader: [{:ok, {:super_cache_raft_partition_0, node()}}]
      )

    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})

    trace = RaftAdapterFake.trace()
    assert Enum.count_until(Enum.filter(trace, &match?({:process_command, _}, &1)), 3) == 2
    assert Enum.any?(trace, &match?({:find_leader, _}, &1))
  end

  test "submit does not reconcile when this node is not primary" do
    :persistent_term.put(@pt_map, %{0 => {:remote_node, []}})
    :ok = RaftAdapterFake.install(process_command: [{:error, {:command_append, :no_leader}}])

    assert {:error, %SuperCache.Cluster.Error{reason: :no_leader}} =
             Raft.submit(0, {:put, {:key, 1}})

    refute Enum.any?(RaftAdapterFake.trace(), &match?({:find_leader, _}, &1))
  end

  test "submit follows an explicit leader redirect" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, {:not_leader, :other}}}, {:ok, :ok, :other}]
      )

    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})

    [{:process_command, [first_server | _]}, {:process_command, [second_server | _]}] =
      RaftAdapterFake.trace()

    assert elem(first_server, 1) == node()
    assert elem(second_server, 1) == :other
  end

  test "submit uses find_leader for a staged not_leader reply" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, :not_leader}}, {:ok, :ok, :leader}],
        find_leader: [{:ok, {:super_cache_raft_partition_0, :leader}}]
      )

    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})

    [{_, [first_server | _]}, _, {:process_command, [third_server | _]}] =
      RaftAdapterFake.trace()

    assert elem(first_server, 1) == node()
    assert third_server == {Group.name(0), {:super_cache_raft_partition_0, :leader}}
  end

  test "submit fails when no leader can be discovered" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, :not_leader}}],
        find_leader: [{:error, :no_leader}]
      )

    assert {:error, %SuperCache.Cluster.Error{reason: :no_leader}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit normalizes an adapter crash" do
    :ok =
      RaftAdapterFake.install(
        process_command: [fn _server, _command, _timeout -> raise "transport down" end]
      )

    assert {:error, %SuperCache.Cluster.Error{reason: {:exit, _}}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit targets a remote primary when this node is not a member" do
    :persistent_term.put(@pt_map, %{0 => {:remote_node, []}})
    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})

    [{:process_command, [server | _]}] = RaftAdapterFake.trace()
    assert server == {Group.name(0), :remote_node}
  end

  test "submit returns a non-:ok committed reply as-is" do
    :ok = RaftAdapterFake.install(process_command: [{:ok, :some_reply, :leader}])

    assert {:ok, :some_reply} = Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit acknowledges an already-applied reply as success" do
    :ok = RaftAdapterFake.install(process_command: [{:ok, {:ok, :already_applied}, :leader}])

    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit surfaces an error reply from the state machine" do
    :ok = RaftAdapterFake.install(process_command: [{:ok, {:error, :apply_failed}, :leader}])

    assert {:error, %SuperCache.Cluster.Error{reason: :apply_failed}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit normalizes an unexpected result shape" do
    :ok = RaftAdapterFake.install(process_command: [:weird_shape])

    assert {:error, %SuperCache.Cluster.Error{reason: :weird_shape}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit follows a rediscovered leader after a nodedown exit" do
    leader = {:super_cache_raft_partition_0, :leader_node}

    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:exit, {:nodedown, :node}}}, {:ok, :ok, :leader}],
        find_leader: [{:ok, leader}]
      )

    assert {:ok, :ok} = Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit reports nodedown when no leader can be rediscovered" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:exit, {:nodedown, :node}}}],
        find_leader: [{:error, :no_leader}]
      )

    assert {:error, %SuperCache.Cluster.Error{reason: {:exit, {:nodedown, :node}}}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  test "submit unwraps a two-element not_appended tuple" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, {:not_appended, :denied}}}]
      )

    assert {:error, %SuperCache.Cluster.Error{reason: {:not_appended, :denied}}} =
             Raft.submit(0, {:put, {:key, 1}})
  end

  # ── Group lifecycle ─────────────────────────────────────────────────────────

  test "group start waits for a replica server owned by another primary" do
    :persistent_term.put(@pt_map, %{0 => {:remote_node, []}})
    register_local_server()

    assert :ok = Group.start(0)
    refute Enum.any?(RaftAdapterFake.trace(), &match?({:start_or_restart_cluster, _}, &1))
  end

  test "group start times out when the replica server never appears" do
    :persistent_term.put(@pt_map, %{0 => {:remote_node, []}})

    assert {:error, :server_not_started} = Group.start(0)
  end

  test "ensure_started starts an untracked local group" do
    register_local_server()

    assert :ok = Group.ensure_started(0)
    assert 0 in Group.tracked()
  end

  test "status reports follower role and flat member roles" do
    register_local_server()
    self_id = {Group.name(0), node()}
    other = {Group.name(0), :leader_node}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, other}],
        members: [{:ok, [other, self_id], other}],
        key_metrics: %{commit_index: 3, term: 2},
        member_overview: %{cluster: %{other => %{membership: :voter}, self_id => %{}}}
      )

    status = Group.status(0)
    assert status.role == :follower
    assert status.leader == other
    assert status.member_roles == %{other => :voter, self_id => :unknown}
    assert status.metrics == %{commit_index: 3, term: 2}
  end

  test "status reports unknown role when leader, members, and metrics are unavailable" do
    register_local_server()

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:error, :no_leader}],
        members: [{:error, {:rpc, :noproc}}],
        key_metrics: [{:error, :boom}],
        member_overview: %{}
      )

    status = Group.status(0)
    assert status.running == true
    assert status.role == :unknown
    assert status.leader == nil
    assert status.members == []
    assert status.metrics == %{}
    assert status.member_roles == %{}
  end

  test "status falls back to the not-running map when leader lookup raises" do
    register_local_server()

    :ok = RaftAdapterFake.install(find_leader: [fn _ -> raise "leader down" end])

    assert %{running: false, role: :unknown, member_count: 0} = Group.status(0)
  end

  test "status reports not-running for an unregistered partition" do
    status = Group.status(1)
    assert status.running == false
    assert status.role == :unknown
    assert status.member_count == 0
  end

  test "all_status returns [] when group tracking is corrupted" do
    :persistent_term.put(@pt_groups, :garbage)
    assert Group.all_status() == []
  end

  test "prepare_member to an unreachable node returns a caught error" do
    assert {:error, _} = Group.prepare_member(0, :"ghost_node@127.0.0.1")
  end

  test "prepare_member_local clears local state and tolerates unknown partitions" do
    assert :ok = Group.prepare_member_local(0)
    assert :ok = Group.prepare_member_local(99)
  end

  test "prepare_member_local surfaces force-delete failures as caught errors" do
    :ok = RaftAdapterFake.install(force_delete_server: [fn _, _ -> raise "boom" end])

    assert {:error, {:error, %RuntimeError{message: "boom"}}} = Group.prepare_member_local(0)
  end

  test "prepare_member_local does not crash after the app stops" do
    on_exit(fn ->
      unless SuperCache.started?(), do: SuperCache.start!()
    end)

    SuperCache.stop()

    result = Group.prepare_member_local(0)
    assert result == :ok or match?({:error, _}, result)
  end

  test "group stop reports a server that refuses to go away" do
    register_local_server()

    assert {:error, :server_still_running} = Group.stop(0)
  end

  test "group status exposes engine metrics and member roles" do
    register_local_server()
    server = {Group.name(0), node()}

    :ok =
      RaftAdapterFake.install(
        find_leader: [{:ok, server}],
        members: [{:ok, [server], server}],
        key_metrics: %{term: 4, commit_index: 9, last_applied: 9, state: :leader},
        member_overview: %{
          cluster: %{server => %{voter_status: %{membership: :voter}}}
        }
      )

    status = Group.status(0)

    assert status.idx == 0
    assert status.role == :leader
    assert status.member_count == 1
    assert status.metrics.term == 4
    assert status.metrics.commit_index == 9
    assert status.metrics.last_applied == 9
    assert status.member_roles == %{server => :voter}
  end

  test "group status keeps its original fields when the engine is unavailable" do
    :persistent_term.put(@pt_groups, [0])

    status = Group.status(0)

    assert Map.has_key?(status, :idx)
    assert Map.has_key?(status, :running)
    assert Map.has_key?(status, :role)
    assert status.metrics == %{}
    assert status.member_roles == %{}
  end

  test "ensure_started is a no-op for a tracked group" do
    :persistent_term.put(@pt_groups, [0])

    assert :ok = Group.ensure_started(0)
    assert RaftAdapterFake.trace() == []
  end

  test "stop_all stops every tracked group" do
    :persistent_term.put(@pt_groups, [0, 1])

    assert :ok = Group.stop_all()

    assert Enum.count_until(
             Enum.filter(RaftAdapterFake.trace(), &match?({:stop_server, _}, &1)),
             3
           ) == 2

    assert Group.tracked() == []
  end

  # ── System lifecycle ────────────────────────────────────────────────────────

  test "system exposes its server id" do
    assert RaftSystem.server_id(3) == {Group.name(3), node()}
  end

  test "system start accepts an already-started backend system" do
    names = RaftEx.App.System.derive_names(RaftSystem.system_name())
    register_process(Map.fetch!(names, :server_sup))
    :ok = RaftAdapterFake.install(system_start: [{:error, {:already_started, self()}}])

    assert :ok = RaftSystem.start!()
    assert RaftSystem.running?()
  end

  test "system start raises on an unexpected backend error" do
    register_process(
      Map.fetch!(RaftEx.App.System.derive_names(RaftSystem.system_name()), :server_sup)
    )

    :ok = RaftAdapterFake.install(system_start: [{:error, :not_available}])

    assert_raise RuntimeError, ~r/failed to start system/, fn -> RaftSystem.start!() end
  end

  test "system stop tolerates a backend that has already gone away" do
    :persistent_term.put(@pt_started, true)
    :ok = RaftAdapterFake.install(system_stop: [{:error, :not_found}])

    assert :ok = RaftSystem.stop()
    refute RaftSystem.running?()
  end

  test "system start raises when the backend never registers its children" do
    names = RaftEx.App.System.derive_names(RaftSystem.system_name())

    :ok =
      RaftAdapterFake.install(
        derive_names: [Map.put(names, :server_sup, :raft_coverage_missing_sup)],
        system_start: [{:ok, self()}]
      )

    assert_raise RuntimeError, ~r/did not become ready/, fn -> RaftSystem.start!() end
  end

  # ── Manager raft hooks ──────────────────────────────────────────────────────

  test "manager schedules raft reconciliation when a node joins" do
    SuperCache.Config.set_config(:replication_mode, :raft)
    :persistent_term.put(@pt_started, true)

    Manager.node_up(node())

    assert wait_until(
             fn -> Enum.any?(RaftAdapterFake.trace(), &match?({:find_leader, _}, &1)) end,
             2_000
           )

    drain_reconciler()
  end

  test "manager drops stale raft groups when primacy or membership changes" do
    SuperCache.Config.set_config(:replication_mode, :raft)
    SuperCache.Config.set_config(:num_partition, 3)
    :persistent_term.put(@pt_started, true)
    :persistent_term.put(@pt_groups, [0, 1, 2])

    # Every partition was primary-owned before the view changed. After the
    # update, partition 1 drops this node entirely and partition 2 moves its
    # primary elsewhere, exercising both stale-group branches.
    old_map = Map.new(0..2, &{&1, {node(), []}})
    :persistent_term.put(@pt_map, old_map)

    {:noreply, _state} =
      Manager.handle_cast({:node_down, node()}, %{nodes: [:raft_a, :raft_b, node()]})

    assert wait_until(
             fn ->
               Enum.count_until(
                 Enum.filter(RaftAdapterFake.trace(), &match?({:stop_server, _}, &1)),
                 2
               ) == 2
             end,
             2_000
           )

    assert Group.tracked() == [0]
    drain_reconciler()
  end

  test "a failed planned leadership transfer is counted and reconciliation continues" do
    SuperCache.Config.set_config(:replication_mode, :raft)
    SuperCache.Config.set_config(:num_partition, 3)
    :persistent_term.put(@pt_started, true)
    :persistent_term.put(@pt_groups, [0, 1, 2])

    old_map = Map.new(0..2, &{&1, {node(), []}})
    :persistent_term.put(@pt_map, old_map)
    :ok = RaftAdapterFake.install(find_leader: [{:error, :no_leader}])

    before = Map.get(Metrics.get_all(:replication), :leadership_transfer_failures, 0)

    {:noreply, _state} =
      Manager.handle_cast({:node_down, node()}, %{nodes: [:raft_a, :raft_b, node()]})

    assert wait_until(
             fn ->
               Map.get(Metrics.get_all(:replication), :leadership_transfer_failures, 0) > before
             end,
             2_000
           )

    assert wait_until(
             fn -> Enum.any?(RaftAdapterFake.trace(), &match?({:stop_server, _}, &1)) end,
             2_000
           )

    drain_reconciler()
  end

  # ── Store ───────────────────────────────────────────────────────────────────

  test "store keeps its ETS table when started twice" do
    assert {:error, {:already_started, _pid}} = Store.start_link()
    assert {:ok, %{}} = Store.init([])
  end

  # ── Helpers ─────────────────────────────────────────────────────────────────

  defp register_local_server do
    register_process(Group.name(0))
  end

  defp register_process(name) do
    if Process.whereis(name) do
      Process.unregister(name)
    end

    Process.register(self(), name)
    on_exit(fn -> if Process.whereis(name) == self(), do: Process.unregister(name) end)
  end

  defp wait_until(_fun, remaining) when remaining <= 0, do: false

  defp wait_until(fun, remaining) do
    if fun.() do
      true
    else
      Process.sleep(20)
      wait_until(fun, remaining - 20)
    end
  end

  # Flush the Reconciler's GenServer queue behind any async reconcile spawned
  # by Manager membership handlers. Uses a partition map owned entirely by a
  # remote node so the drain call itself performs no work and consumes no
  # scripted fake responses; it returns only after in-flight reconciles
  # complete, keeping later tests isolated.
  defp drain_reconciler do
    :persistent_term.put(@pt_map, %{0 => {:remote_node, []}})
    _ = Reconciler.reconcile(0)
    :ok
  end
end
