defmodule Beat.V2 do
  @moduledoc """
  BEAT Protocol v2.2.1 client for Elixir — idiomatic wrapper over the
  Erlang v2 SDK in `sdk/erlang` (`:beat_v2` / `:beat_v2_pool`), zero
  Hex dependencies.

      {:ok, c} = Beat.V2.connect(host: "127.0.0.1", port: 5555)
      {:ok, :ok} = Beat.V2.set(c, "k", "v")
      {:ok, "v"} = Beat.V2.get(c, "k")
      {:ok, [:ok, "v"]} = Beat.V2.batch(c, [{:set, "a", "1"}, {:get, "a"}])
      :ok = Beat.V2.close(c)

  Contract (frozen spec v2.2.1): HELLO negotiation with directional
  limits + feature intersection; errors carry `execution_state`
  (`:not_executed | :maybe_committed | :executed_partial |
  :executed_failed`) and maybe-committed mutations are never
  auto-retried; BATCH is an envelope, not a transaction; MSET partial
  outcomes carry `applied_count` + `outcome_bitmap` in error details;
  idempotency keys are single-key/single-shard only; durability
  L0-L3; no compression/QUIC in v2; AUTH refused on plaintext unless
  `allow_insecure_auth: true`; v1 fallback only when
  `fallback_v1: true` (never silent, never with an auth token).

  `get/2` returns `{:ok, nil}` for a missing key (empty value is
  `{:ok, ""}`, distinct from missing). Per-op options are keyword
  lists: `quiet:`, `durability:`, `deadline_ms:`,
  `idempotency_key:` (16 bytes), `trace_id:` (16 bytes).
  """

  @type client :: :beat_v2.client()
  @type error :: :beat_v2.error()

  @doc "Connect + HELLO. Options: `:host`, `:port`, `:timeout` (ms), `:tls`, `:fallback_v1`, `:auth_token`, `:allow_insecure_auth`, `:client_id`, `:client_name`, `:features_required`, `:hello_timeout`."
  def connect(opts \\ []), do: :beat_v2.connect(normalize(opts))

  @doc "Redial + HELLO + resubscribe. Never replays writes."
  def reconnect(client), do: :beat_v2.reconnect(client)

  def close(client), do: :beat_v2.close(client)
  def closed?(client), do: :beat_v2.is_closed(client)
  def hello(client), do: :beat_v2.hello(client)
  def protocol_version(client), do: :beat_v2.protocol_version(client)

  def ping(client), do: :beat_v2.ping(client)
  def ping(client, payload), do: :beat_v2.ping(client, payload)
  def get(client, key, opts \\ []), do: nilify(:beat_v2.get(client, key, op_opts(opts)))
  def set(client, key, value, opts \\ []), do: :beat_v2.set(client, key, value, op_opts(opts))
  def del(client, key, opts \\ []), do: :beat_v2.del(client, key, op_opts(opts))
  def incr(client, key, opts \\ []), do: :beat_v2.incr(client, key, op_opts(opts))
  def incrby(client, key, delta, opts \\ []), do: :beat_v2.incrby(client, key, delta, op_opts(opts))
  def decrby(client, key, delta, opts \\ []), do: :beat_v2.decrby(client, key, delta, op_opts(opts))
  def setctr(client, key, value, opts \\ []), do: :beat_v2.setctr(client, key, value, op_opts(opts))
  def addset(client, key, member, opts \\ []), do: :beat_v2.addset(client, key, member, op_opts(opts))
  def delset(client, key, member, opts \\ []), do: :beat_v2.delset(client, key, member, op_opts(opts))
  def hasset(client, key, member), do: :beat_v2.hasset(client, key, member)
  def card(client, key), do: :beat_v2.card(client, key)
  def members(client, key, cursor \\ 0, count \\ 1000),
    do: :beat_v2.members(client, key, cursor, count)
  def expire(client, key, ttl_ms, opts \\ []), do: :beat_v2.expire(client, key, ttl_ms, op_opts(opts))
  def ttl(client, key), do: :beat_v2.ttl(client, key)
  def setex(client, key, ttl_ms, value, opts \\ []),
    do: :beat_v2.setex(client, key, ttl_ms, value, op_opts(opts))
  def addsetex(client, key, ttl_ms, member), do: :beat_v2.addsetex(client, key, ttl_ms, member)
  def publish(client, channel, message, opts \\ []),
    do: :beat_v2.publish(client, channel, message, op_opts(opts))
  def subscribe(client, channel), do: :beat_v2.subscribe(client, channel)
  def psubscribe(client, pattern), do: :beat_v2.psubscribe(client, pattern)
  def unsubscribe(client, channel \\ nil) do
    case channel do
      nil -> :beat_v2.unsubscribe(client)
      ch -> :beat_v2.unsubscribe(client, ch)
    end
  end
  def channels(client, pattern \\ nil) do
    case pattern do
      nil -> :beat_v2.channels(client)
      p -> :beat_v2.channels(client, p)
    end
  end
  def stats(client), do: :beat_v2.stats(client)
  def cancel(client, target_id), do: :beat_v2.cancel(client, target_id)
  def hset(client, key, field, value), do: :beat_v2.hset(client, key, field, value)
  def hget(client, key, field), do: nilify(:beat_v2.hget(client, key, field))
  def hdel(client, key, field), do: :beat_v2.hdel(client, key, field)
  def hgetall(client, key), do: :beat_v2.hgetall(client, key)
  def hlen(client, key), do: :beat_v2.hlen(client, key)
  def hincrby(client, key, field, delta), do: :beat_v2.hincrby(client, key, field, delta)
  def scan(client, prefix, cursor \\ 0, count \\ 1000),
    do: :beat_v2.scan(client, prefix, cursor, count)
  def mget(client, keys, opts \\ []) do
    case :beat_v2.mget(client, keys, op_opts(opts)) do
      {:ok, vals} -> {:ok, Enum.map(vals, &nilify_value/1)}
      other -> other
    end
  end
  def mset(client, pairs, opts \\ []), do: :beat_v2.mset(client, pairs, op_opts(opts))

  @doc "Next queued PUSH: `{:ok, %{channel:, pattern:, seq:, epoch:, payload:}}`."
  def recv_push(client, timeout \\ 5_000), do: :beat_v2.recv_push(client, timeout)

  @doc """
  Pipeline: N frames, one write, FIFO replies. Commands are tuples
  like `{:set, k, v}`, `{:get, k}`, optionally with a trailing
  options map/keyword. Quiet commands yield `:quiet`.
  """
  def pipeline(client, cmds) do
    case :beat_v2.pipeline(client, Enum.map(cmds, &normalize_cmd/1)) do
      {:ok, results} -> {:ok, Enum.map(results, &nilify_value/1)}
      other -> other
    end
  end

  @doc """
  BATCH envelope: per-op results/errors in place, not atomic.
  Outer options: `durability:`, `deadline_ms:`.
  """
  def batch(client, cmds, outer_opts \\ []) do
    case :beat_v2.batch(client, Enum.map(cmds, &normalize_cmd/1), op_opts(outer_opts)) do
      {:ok, results} -> {:ok, Enum.map(results, &nilify_value/1)}
      other -> other
    end
  end

  defp nilify({:ok, :undefined}), do: {:ok, nil}
  defp nilify(other), do: other

  defp nilify_value(:undefined), do: nil
  defp nilify_value(list) when is_list(list), do: Enum.map(list, &nilify_value/1)
  defp nilify_value(other), do: other

  defp normalize_cmd(cmd) when is_tuple(cmd) do
    list = Tuple.to_list(cmd)

    case List.last(list) do
      opts when is_list(opts) ->
        List.to_tuple(List.replace_at(list, -1, op_opts(opts)))

      _ ->
        cmd
    end
  end

  defp op_opts(opts) when is_map(opts), do: opts
  defp op_opts(opts) when is_list(opts), do: Map.new(opts)

  defp normalize(opts) when is_map(opts) do
    Map.new(opts, fn
      {:tls, tls} when is_list(tls) -> {:tls, normalize(tls)}
      {k, v} -> {k, v}
    end)
  end

  defp normalize(opts) when is_list(opts) do
    opts
    |> Enum.map(fn
      {:tls, tls} when is_list(tls) -> {:tls, normalize(tls)}
      {k, v} -> {k, v}
    end)
    |> Map.new()
  end
end

defmodule Beat.V2.Pool do
  @moduledoc """
  Bounded connection pool (wrapper over `:beat_v2_pool`). Exclusive
  checkout; the borrower process drives the socket directly.
  Options: all `Beat.V2.connect/1` options plus `:size` (default 16),
  `:prewarm`, `:ping_on_acquire`.
  """

  def start_link(opts \\ []), do: :beat_v2_pool.start_link(Map.new(opts))
  def stop(pool), do: :beat_v2_pool.stop(pool)

  @doc "Borrow a client, run `fun.(client)`, always return/discard it."
  def with_client(pool, fun) when is_function(fun, 1) do
    :beat_v2_pool.with_client(pool, fun)
  end

  def with_client(pool, timeout, fun) when is_function(fun, 1) do
    :beat_v2_pool.with_client(pool, timeout, fun)
  end

  def checkout(pool, timeout \\ :infinity), do: :beat_v2_pool.checkout(pool, timeout)
  def try_checkout(pool), do: :beat_v2_pool.try_checkout(pool)
  def checkin(pool, client, health \\ :ok), do: :beat_v2_pool.checkin(pool, client, health)
  def stats(pool), do: :beat_v2_pool.stats(pool)
end
