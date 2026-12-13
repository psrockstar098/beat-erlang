defmodule BeatTest do
  use ExUnit.Case, async: false

  # Real-server integration tests:
  #   BEAT_ADDR=127.0.0.1:5555 mix test
  # Without BEAT_ADDR every test is skipped (reported, not hidden).

  defp opts do
    case System.get_env("BEAT_ADDR") do
      nil -> nil
      addr ->
        [host, port] = String.split(addr, ":", parts: 2)
        [host: host, port: String.to_integer(port), timeout: 5_000]
    end
  end

  defp uniq(p), do: "#{p}-#{System.unique_integer([:positive])}"

  defp with_client(fun) do
    case opts() do
      nil -> :skipped
      o ->
        {:ok, c} = Beat.connect(o)
        try do fun.(c) after Beat.close(c) end
    end
  end

  test "basic ops, counters, sets, expiry" do
    with_client(fn c ->
      k = uniq("basic")
      assert :ok = Beat.ping(c)
      assert {:ok, nil} = Beat.get(c, k)
      assert :ok = Beat.set(c, k, "hello")
      assert {:ok, "hello"} = Beat.get(c, k)
      assert {:ok, true} = Beat.del(c, k)
      assert {:ok, false} = Beat.del(c, k)

      ctr = uniq("ctr")
      assert {:ok, 1} = Beat.incr(c, ctr)
      assert {:ok, 11} = Beat.incrby(c, ctr, 10)
      assert {:ok, 8} = Beat.decr(c, ctr, 3)
      assert {:ok, 7} = Beat.decr(c, ctr)

      s = uniq("set")
      assert :ok = Beat.addset(c, s, "b")
      assert :ok = Beat.addset(c, s, "a")
      assert {:ok, true} = Beat.hasset(c, s, "a")
      assert {:ok, 2} = Beat.card(c, s)
      assert {:ok, ["a", "b"]} = Beat.members(c, s)
      assert {:ok, true} = Beat.delset(c, s, "a")

      e = uniq("exp")
      assert {:ok, -2} = Beat.ttl(c, e)
      assert :ok = Beat.set(c, e, "v")
      assert {:ok, -1} = Beat.ttl(c, e)
      assert {:ok, true} = Beat.expire(c, e, 60)
      assert {:ok, ttl} = Beat.ttl(c, e)
      assert ttl > 0 and ttl <= 60
    end)
  end

  test "pipeline, validation, server error" do
    with_client(fn c ->
      k = uniq("pipe")
      assert {:ok, [:ok, {:ok, "1"}, {:ok, 1}]} =
               Beat.pipeline(c, [{:set, k, "1"}, {:get, k}, {:incr, uniq("c")}])

      assert {:error, {:invalid_token, _}} = Beat.get(c, "has space")
      assert :ok = Beat.ping(c)
      assert {:error, {:server, _}} = Beat.command(c, "NOSUCHCMD")
      assert :server = Beat.kind(Beat.command(c, "NOSUCHCMD"))
    end)
  end

  test "pub/sub dedicated connection" do
    case opts() do
      nil -> :skipped
      o ->
        chan = uniq("chan")
        {:ok, sub} = Beat.subscribe_conn(o, chan)
        {:ok, c} = Beat.connect(o)
        assert {:ok, 1} = Beat.publish(c, chan, "hello")
        assert_receive {:beat_msg, ^chan, "hello"}, 3_000
        send(sub, :beat_close)
        Beat.close(c)
    end
  end

  test "pool" do
    case opts() do
      nil -> :skipped
      o ->
        {:ok, pool} = Beat.Pool.start_link(Keyword.put(o, :size, 2))
        assert :ok = Beat.Pool.with_client(pool, &Beat.ping/1)
        {:ok, a} = Beat.Pool.checkout(pool)
        {:ok, b} = Beat.Pool.checkout(pool)
        assert {:error, :pool_exhausted} = Beat.Pool.try_checkout(pool)
        :ok = Beat.Pool.checkin(pool, a)
        :ok = Beat.Pool.checkin(pool, b, :broken)
        assert :ok = Beat.Pool.with_client(pool, &Beat.ping/1)
        Beat.Pool.stop(pool)
    end
  end
end
