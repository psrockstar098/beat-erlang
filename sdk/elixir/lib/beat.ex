defmodule Beat do
  @moduledoc """
  Beat client SDK for Elixir — a thin, idiomatic wrapper over the
  Erlang SDK in `sdk/erlang` (`:beat` / `:beat_pool`), zero Hex
  dependencies. Same semantics as Go/C/JS/Erlang: no hidden retries,
  reconnect redials only and never replays a write, typed errors.

  One connection per client handle, driven directly by the calling
  process (no GenServer hop per operation). Use `Beat.Pool` to bound
  connections for concurrent callers.

      {:ok, c} = Beat.connect(host: "127.0.0.1", port: 5555)
      :ok = Beat.set(c, "greeting", "hello")
      {:ok, "hello"} = Beat.get(c, "greeting")
      {:ok, n} = Beat.incr(c, "visits")
      {:ok, [:ok, {:ok, "1"}]} =
        Beat.pipeline(c, [{:set, "a", "1"}, {:get, "a"}])
      :ok = Beat.close(c)

  Errors: `{:error, {:invalid_token, _} | {:server, msg} | {:io, _} |
  :timeout | :closed | {:protocol, _} | {:tls, _} | :pool_exhausted}`.
  `get/2` returns `{:ok, nil}` for a missing key.
  """

  @type client :: :beat.client()
  @type error :: :beat.error()

  @doc "Connect. Options: `:host`, `:port`, `:timeout` (ms), `:tls` (map/keyword: `:cacertfile`, `:certfile`, `:keyfile`, `:server_name`, `:insecure_skip_verify`)."
  def connect(opts \\ []), do: :beat.connect(normalize(opts))

  @doc "Dial-only connect with bounded backoff (never replays an operation)."
  def connect_retry(opts \\ [], backoff \\ nil)
  def connect_retry(opts, nil), do: :beat.connect_retry(normalize(opts))
  def connect_retry(opts, backoff), do: :beat.connect_retry(normalize(opts), normalize(backoff))

  @doc "Redial a (possibly dead) client. The failed operation is never replayed."
  def reconnect(client), do: :beat.reconnect(client)
  def reconnect(client, backoff), do: :beat.reconnect(client, normalize(backoff))

  def close(client), do: :beat.close(client)
  def closed?(client), do: :beat.is_closed(client)

  def ping(client), do: :beat.ping(client)
  def get(client, key), do: nilify(:beat.get(client, key))
  def set(client, key, value), do: :beat.set(client, key, value)
  def del(client, key), do: :beat.del(client, key)
  def incr(client, key), do: :beat.incr(client, key)
  def incrby(client, key, delta), do: :beat.incrby(client, key, delta)
  def decr(client, key), do: :beat.decr(client, key)
  def decr(client, key, delta), do: :beat.decr(client, key, delta)
  def addset(client, key, member), do: :beat.addset(client, key, member)
  def hasset(client, key, member), do: :beat.hasset(client, key, member)
  def delset(client, key, member), do: :beat.delset(client, key, member)
  def card(client, key), do: :beat.card(client, key)
  def members(client, key), do: :beat.members(client, key)
  def expire(client, key, seconds), do: :beat.expire(client, key, seconds)
  def ttl(client, key), do: :beat.ttl(client, key)
  def publish(client, channel, message), do: :beat.publish(client, channel, message)

  @doc "Subscribe on this connection; deliveries are read with `recv_msg/2` (interleaved deliveries during other ops are stashed in order)."
  def subscribe(client, channel), do: :beat.subscribe(client, channel)

  @doc "Next pub/sub delivery on a subscribed connection: `{:ok, channel, message}`."
  def recv_msg(client, timeout \\ nil)
  def recv_msg(client, nil), do: :beat.recv_msg(client)
  def recv_msg(client, timeout), do: :beat.recv_msg(client, timeout)

  @doc """
  Dedicated subscription connection. Spawns a receiver that forwards
  `{:beat_msg, channel, message}` to `pid` (default: caller).
  Stop it by sending it `:beat_close`.
  """
  def subscribe_conn(opts, channel, pid \\ self()) do
    :beat.subscribe_conn(normalize(opts), channel, pid)
  end

  @doc "Generic command: any protocol verb, generic reply parse."
  def command(client, name, args \\ []), do: nilify(:beat.command(client, name, args))

  @doc """
  Pipeline: one write, N replies in order. Commands are tuples like
  `{:set, k, v}`, `{:get, k}`, `{:incr, k}`, `{:ping}`. An invalid
  token anywhere sends nothing; partial failure fills the rest with
  the error.
  """
  def pipeline(client, cmds) do
    case :beat.pipeline(client, cmds) do
      {:ok, results} -> {:ok, Enum.map(results, &nilify/1)}
      other -> other
    end
  end

  @doc "Classify an error: `:ok | :invalid_token | :server | :io | :timeout | :closed | :protocol | :tls | :pool_exhausted`."
  def kind(result), do: :beat.kind(result)

  @doc "Whether a failed dial is worth retrying (io/timeout only)."
  def dial_retryable?(error), do: :beat.dial_retryable(error)

  def default_backoff, do: :beat.default_backoff()

  defp nilify({:ok, :undefined}), do: {:ok, nil}
  defp nilify(other), do: other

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

defmodule Beat.Pool do
  @moduledoc """
  Bounded connection pool (wrapper over `:beat_pool`). Exclusive
  checkout; the borrower process drives the socket directly.
  Options: all `Beat.connect/1` options plus `:size` (default 16),
  `:prewarm`, `:ping_on_acquire`.
  """

  def start_link(opts \\ []), do: :beat_pool.start_link(Map.new(opts))
  def stop(pool), do: :beat_pool.stop(pool)

  @doc "Borrow a client, run `fun.(client)`, always return/discard it."
  def with_client(pool, fun) when is_function(fun, 1) do
    :beat_pool.with_client(pool, fun)
  end

  def with_client(pool, timeout, fun) when is_function(fun, 1) do
    :beat_pool.with_client(pool, timeout, fun)
  end

  def checkout(pool, timeout \\ :infinity), do: :beat_pool.checkout(pool, timeout)
  def try_checkout(pool), do: :beat_pool.try_checkout(pool)
  def checkin(pool, client, health \\ :ok), do: :beat_pool.checkin(pool, client, health)
  def stats(pool), do: :beat_pool.stats(pool)
end
