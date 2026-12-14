defmodule SuperCache.Bootstrap.Validation do
  @moduledoc """
  Shared option validation for the local and distributed bootstraps.

  Both `SuperCache.Bootstrap` and `SuperCache.Cluster.Bootstrap` validate
  the same `:num_partition` and `:replication_factor` options with the same
  rules and messages; the implementations live here once.
  """

  @doc false
  def validate_num_partition!(opts) do
    case Keyword.get(opts, :num_partition) do
      nil ->
        :ok

      n when is_integer(n) and n > 0 ->
        :ok

      other ->
        raise ArgumentError, "num_partition must be a positive integer, got: #{inspect(other)}"
    end
  end

  @doc false
  def validate_replication_factor!(opts) do
    case Keyword.get(opts, :replication_factor) do
      nil ->
        :ok

      n when is_integer(n) and n >= 1 ->
        :ok

      other ->
        raise ArgumentError,
              "replication_factor must be a positive integer, got: #{inspect(other)}"
    end
  end
end
