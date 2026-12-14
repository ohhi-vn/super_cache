defmodule SuperCache.Cluster.FaultInjectionTest do
  @moduledoc """
  Fault-injection cluster tests: a peer is killed while writes are in
  flight, per replication mode. Every write reported successful before or
  during the kill must remain readable from the surviving majority, and
  writes after the kill must keep working on the remaining nodes.

  Each write uses a distinct first element (the storage key) whose
  partition is primary-owned by the local test node, so the surviving
  majority is deterministic and records do not overwrite each other.
  """

  use SuperCache.ClusterCase

  setup_all do
    setup_cluster!(:fault_peer1, :fault_peer2)
  end

  for mode <- [:async, :sync, :strong] do
    test "kill mid-write (#{mode}) preserves every successful write", %{
      agent: agent,
      peer1: _peer1,
      peer2: peer2,
      node1: node1,
      node2: node2
    } do
      mode = unquote(mode)
      set_mode(mode)
      keys = Map.new(1..40, fn i -> {i, local_primary_key(mode, i)} end)

      try do
        {:ok, successes} = Agent.start_link(fn -> [] end)

        writer =
          Task.async(fn ->
            Enum.each(1..40, fn i ->
              case SuperCache.put({keys[i], mode, {:v, i}}) do
                true -> Agent.update(successes, &[i | &1])
                _ -> :ok
              end
            end)
          end)

        assert wait_until(fn -> Enum.count_until(Agent.get(successes, & &1), 5) == 5 end, 15_000),
               "writer made no progress before the kill (#{mode})"

        stop_peer(peer2)

        assert wait_until(fn -> node2 not in Manager.live_nodes() end, 10_000),
               "node2 did not leave live_nodes after stop (#{mode})"

        wait_cluster_stable(2)

        Task.await(writer, 60_000)
        done = Agent.get(successes, & &1)
        assert done != []

        for i <- done do
          assert_node_has(node(), keys[i], keys[i], [{keys[i], mode, {:v, i}}], 15_000)
        end

        # Writes keep working on the surviving majority.
        assert wait_until(
                 fn -> SuperCache.put({keys[1], mode, :after}) == true end,
                 15_000
               )
      after
        restart_peer2(agent, node1)
      end
    end
  end

  defp local_primary_key(mode, i) do
    Enum.find_value(0..200, fn n ->
      candidate = :"killwrite_#{mode}_#{i}_#{n}"

      {primary, _replicas} =
        Manager.get_replicas(SuperCache.Partition.get_partition_order(candidate))

      if primary == node(), do: candidate
    end) || flunk("no local-primary key found")
  end

  defp set_mode(mode) do
    SuperCache.Config.set_config(:replication_mode, mode)

    on_exit(fn ->
      SuperCache.Config.set_config(:replication_mode, :async)
    end)
  end

  defp restart_peer2(agent, node1) do
    state = Agent.get(agent, & &1)

    if state.node2 in Manager.live_nodes() do
      :ok
    else
      {new_peer2, new_node2} = restart_peer(:fault_peer2)
      Agent.update(agent, fn s -> %{s | peer2: new_peer2, node2: new_node2} end)
      restart_node_monitor(nodes: [node1, new_node2])
      wait_cluster_stable(3)
    end
  catch
    _, _ -> :ok
  end
end
