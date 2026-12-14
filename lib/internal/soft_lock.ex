defmodule SuperCache.Internal.SoftLock do
  @moduledoc """
  Shared soft per-name lock for Queue and Stack structural mutations.

  The lock is an ETS row `{lock_key, {holder_pid, locked_at}}` claimed with
  `insert_new`. A lock is reclaimable only when its holder process is dead:
  age-based reclamation is unsafe because a live holder descheduled under
  load can exceed any age threshold inside its bounded critical section,
  and stealing its lock admits a second writer concurrently, losing
  updates. Callers bound their spin-waiting instead.
  """

  alias SuperCache.Storage

  @spec acquire(atom | :ets.tid(), term) :: :ok | :contended
  def acquire(partition, lock_key) do
    now = System.monotonic_time(:millisecond)
    lock_value = {self(), now}

    if Storage.insert_new({lock_key, lock_value}, partition) do
      :ok
    else
      reclaim(partition, lock_key, lock_value)
    end
  end

  @spec with_lock(atom | :ets.tid(), term, (-> term)) :: term | :contended
  def with_lock(partition, lock_key, fun) do
    case acquire(partition, lock_key) do
      :ok ->
        try do
          fun.()
        after
          release(partition, lock_key)
        end

      :contended ->
        :contended
    end
  end

  @spec release(atom | :ets.tid(), term) :: :ok
  def release(partition, lock_key) do
    case Storage.get(lock_key, partition) do
      [{_, {pid, _}}] when pid == self() ->
        Storage.delete(lock_key, partition)

      _ ->
        :ok
    end
  end

  defp reclaim(partition, lock_key, lock_value) do
    case Storage.get(lock_key, partition) do
      [{_, {holder_pid, _locked_at}}] ->
        if stale?(holder_pid) do
          replace(partition, lock_key, lock_value)
        else
          :contended
        end

      [_legacy_or_malformed] ->
        :contended

      [] ->
        :contended
    end
  end

  defp stale?(holder_pid) when holder_pid == self(), do: false

  defp stale?(holder_pid) do
    not Process.alive?(holder_pid)
  end

  defp replace(partition, lock_key, lock_value) do
    Storage.delete(lock_key, partition)

    if Storage.insert_new({lock_key, lock_value}, partition) do
      :ok
    else
      :contended
    end
  end
end
