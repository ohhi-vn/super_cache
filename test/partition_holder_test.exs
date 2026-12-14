defmodule SuperCache.Partition.HolderTest do
  use ExUnit.Case, async: false

  alias SuperCache.Partition.Holder

  setup_all do
    if SuperCache.started?() do
      SuperCache.stop()
      Process.sleep(100)
    end

    SuperCache.start!()
    :ok
  end

  setup do
    Holder.clean()
    :ok
  end

  test "set & get partition order" do
    Holder.set(0)
    assert :"SuperCache.Storage.Ets_0" == Holder.get(0)
  end

  test "get all partitions" do
    Holder.set(0)
    partitions = Holder.get_all()
    assert Enum.count_until(partitions, 2) == 1
  end
end
