defmodule SuperCache.StructTest do
  use ExUnit.Case, async: false
  doctest SuperCache

  alias SuperCache.Struct

  defmodule MyStruct do
    defstruct [:id, :data]
  end

  defmodule OtherStruct do
    defstruct [:ref, :data]
  end

  setup_all do
    if SuperCache.started?() do
      SuperCache.stop()
      Process.sleep(100)
    end

    SuperCache.start!()
    :ok
  end

  setup do
    SuperCache.delete_all()
    Struct.init(%MyStruct{}, :id)
    :ok
  end

  test "add & get data" do
    data = %MyStruct{id: 1, data: :a}
    Struct.add(data)
    {:ok, result} = Struct.get(%MyStruct{id: 1})
    assert data == result
  end

  test "add overwrite old data" do
    data1 = %MyStruct{id: 1, data: :a}
    Struct.add(data1)
    data2 = %MyStruct{id: 1, data: :b}
    Struct.add(data2)

    {:ok, result} = Struct.get(%MyStruct{id: 1})
    assert data2 == result
  end

  test "remove data" do
    data = %MyStruct{id: 1, data: :a}
    Struct.add(data)
    Struct.remove(data)
    result = Struct.get(%MyStruct{id: 1})

    assert match?({:error, _}, result)
  end

  test "remove all data" do
    data1 = %MyStruct{id: 1, data: :a}
    Struct.add(data1)
    data2 = %MyStruct{id: 2, data: :b}
    Struct.add(data2)
    Struct.remove_all(%MyStruct{})
    {:ok, result} = Struct.get_all(%MyStruct{})
    assert [] == result
  end

  test "local_get_key_field/1 reports a missing key field" do
    assert {:error, :key_not_found} = Struct.local_get_key_field(OtherStruct)
  end

  test "get/1 repopulates the key-field cache from storage on a cache miss" do
    data = %MyStruct{id: 7, data: :cached}
    Struct.add(data)

    :persistent_term.erase({{SuperCache.Struct, :key_field}, MyStruct})

    # Re-store the key-field record directly: parallel async suites call
    # delete_all/0 between this module's setup and the assertion.
    part = SuperCache.Partition.get_partition({:struct_storage, MyStruct})
    SuperCache.Storage.put({{:struct_storage, :key, MyStruct}, :id}, part)

    assert {:ok, ^data} = Struct.get(%MyStruct{id: 7})

    assert :id == :persistent_term.get({{SuperCache.Struct, :key_field}, MyStruct})
  end

  test "local init, remove, and remove_all surface WAL failures" do
    data = %MyStruct{id: 3, data: :a}
    assert {:ok, ^data} = Struct.add(data)

    ns = {:struct_storage, MyStruct}
    order = SuperCache.Partition.get_partition_order(ns)
    pt_key = {SuperCache.Cluster.Manager, :partition_map}
    original_map = :persistent_term.get(pt_key, %{})
    previous_mode = SuperCache.Config.get_config(:replication_mode, :async)

    :persistent_term.put(pt_key, Map.put(original_map, order, {node(), [:struct_dead@host]}))
    SuperCache.Config.set_config(:replication_mode, :strong)
    Application.put_env(:super_cache, :wal, max_pending: 0)

    on_exit(fn ->
      :persistent_term.put(pt_key, original_map)
      SuperCache.Config.set_config(:replication_mode, previous_mode)
      Application.delete_env(:super_cache, :wal)
    end)

    assert {:error, _} = Struct.local_init(%MyStruct{id: 9}, :id)
    assert {:error, _} = Struct.local_remove(data)
    assert {:error, _} = Struct.local_remove_all(%MyStruct{})
  end
end
