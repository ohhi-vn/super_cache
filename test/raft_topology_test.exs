defmodule SuperCache.Cluster.Raft.TopologyTest do
  use ExUnit.Case, async: false

  alias SuperCache.Cluster.Raft.Topology

  @pt_key {Topology, :status}

  setup do
    previous_mode = SuperCache.Config.get_config(:replication_mode, :async)
    previous_status = :persistent_term.get(@pt_key, nil)

    on_exit(fn ->
      SuperCache.Config.set_config(:replication_mode, previous_mode)

      case previous_status do
        nil -> :persistent_term.erase(@pt_key)
        value -> :persistent_term.put(@pt_key, value)
      end
    end)

    :ok
  end

  test "refresh/0 erases the stored status and returns nil in non-raft mode" do
    SuperCache.Config.set_config(:replication_mode, :async)

    :persistent_term.put(@pt_key, %{
      node_count: 1,
      replication_factor: 2,
      recommended_nodes: 3,
      status: :underprovisioned,
      evaluated_at: 0
    })

    assert Topology.refresh() == nil
    assert :persistent_term.get(@pt_key, nil) == nil
    assert Topology.status() == nil
  end

  test "refresh/1 stores an underprovisioned status in raft mode" do
    SuperCache.Config.set_config(:replication_mode, :raft)

    status = Topology.refresh([node()])

    assert status.status == :underprovisioned
    assert status.recommended_nodes == 3
    assert Topology.status() == status
  end

  test "refresh/1 reports healthy at the recommended node count" do
    SuperCache.Config.set_config(:replication_mode, :raft)

    nodes = for i <- 1..3, do: :"topology_node_#{i}@127.0.0.1"
    status = Topology.refresh(nodes)

    assert status.status == :ok
    assert Topology.status() == status
  end
end
