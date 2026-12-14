defmodule SuperCache.Cluster.RaftAdapterUnwrapTest do
  use ExUnit.Case, async: false

  alias SuperCache.Cluster.Raft.Adapter
  alias SuperCache.Test.RaftAdapterFake

  setup do
    previous_adapter = Application.get_env(:super_cache, :raft_adapter)
    Application.put_env(:super_cache, :raft_adapter, RaftAdapterFake)
    :ok = RaftAdapterFake.install()

    on_exit(fn ->
      RaftAdapterFake.uninstall()

      case previous_adapter do
        nil -> Application.delete_env(:super_cache, :raft_adapter)
        value -> Application.put_env(:super_cache, :raft_adapter, value)
      end
    end)

    :ok
  end

  test "unwraps a single staged error to its bare cause" do
    assert {:error, :backpressure} =
             Adapter.unwrap_staged({:error, {:command_append, :backpressure}})

    assert {:error, :already_member} =
             Adapter.unwrap_staged({:error, {:membership, :already_member}})

    assert {:error, :already_voter} =
             Adapter.unwrap_staged({:error, {:membership, :already_voter}})
  end

  test "unwraps an already-staged inner durable-write error" do
    assert {:error, :wal_down} = Adapter.unwrap_staged({:error, {:wal_append, :wal_down}})
  end

  test "unwraps nested stages repeatedly" do
    assert {:error, :timeout} =
             Adapter.unwrap_staged({:error, {:rpc, {:transport_call, :timeout}}})
  end

  test "keeps a staged cause tuple whose head is not a stage" do
    assert {:error, {:not_leader, :other}} =
             Adapter.unwrap_staged({:error, {:command_append, {:not_leader, :other}}})

    assert {:error, {:not_appended, :denied, %{}, []}} =
             Adapter.unwrap_staged({:error, {:command_append, {:not_appended, :denied, %{}, []}}})
  end

  test "passes non-stage errors and successes through unchanged" do
    assert {:error, {:already_started, _pid}} =
             Adapter.unwrap_staged({:error, {:already_started, self()}})

    assert {:error, :boom} = Adapter.unwrap_staged({:error, :boom})
    assert {:timeout, :server} = Adapter.unwrap_staged({:timeout, :server})
    assert {:ok, :leader} = Adapter.unwrap_staged({:ok, :leader})
    assert :ok = Adapter.unwrap_staged(:ok)
  end

  test "delegations through the fake backend are unwrapped" do
    :ok =
      RaftAdapterFake.install(
        process_command: [{:error, {:command_append, {:not_leader, :other}}}],
        members: [{:error, {:rpc, :noproc}}],
        promote_member: [{:error, {:membership, :not_caught_up}}]
      )

    assert {:error, {:not_leader, :other}} =
             Adapter.process_command(:server, {:put, {:k, 1}}, 1_000)

    assert {:error, :noproc} = Adapter.members(:server, 1_000)
    assert {:error, :not_caught_up} = Adapter.promote_member(:leader, :server, 1_000)
  end
end
