# BEAT v2 Elixir bench: Beat.V2 wrapper vs raw :gen_tcp v2 frames,
# same run, 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
# batch100 concurrent pool pubsub). Raw collects values. In-VM mock
# by default (no v2 server on origin/main yet): client codec +
# loopback, NOT the real Zig server. BEAT_V2_ADDR=host:port for real.
#
#   mix run bench/bench_v2.exs        (BENCH_OPS=10000 default 20000)

ops = String.to_integer(System.get_env("BENCH_OPS", "20000"))
val = String.duplicate("x", 16)

defmodule BenchMock do
  def start do
    store = :ets.new(:bench_store, [:public, :set])
    subs = :ets.new(:bench_subs, [:public, :bag])
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: :raw, active: false,
                          reuseaddr: true, nodelay: true])
    {:ok, port} = :inet.port(listen)
    spawn(fn -> accept(listen, store, subs) end)
    port
  end

  defp accept(listen, store, subs) do
    case :gen_tcp.accept(listen) do
      {:ok, sock} ->
        :inet.setopts(sock, nodelay: true)
        spawn(fn -> serve(sock, store, subs, "") end)
        accept(listen, store, subs)

      {:error, _} ->
        :ok
    end
  end

  defp reply(type, body \\ ""),
    do: <<type, 0, 0::16-little, byte_size(body)::32-little, body::binary>>

  defp serve(sock, store, subs, buf) do
    case :beat_v2.parse_frame(buf) do
      {:ok, frame, rest} ->
        out = handle(sock, store, subs, frame)

        if Bitwise.band(frame.flags, 0x01) == 0,
          do: :gen_tcp.send(sock, out)

        if frame.type == 0x1A,
          do: :gen_tcp.close(sock),
          else: serve(sock, store, subs, rest)

      :incomplete ->
        case :gen_tcp.recv(sock, 0, 30_000) do
          {:ok, chunk} -> serve(sock, store, subs, buf <> chunk)
          {:error, _} -> :gen_tcp.close(sock)
        end

      {:error, _} ->
        :gen_tcp.close(sock)
    end
  end

  defp handle(sock, store, subs, frame) do
    key = binary_part(frame.body, 0, frame.hint)
    args = binary_part(frame.body, frame.hint, byte_size(frame.body) - frame.hint)

    case frame.type do
      0x00 ->
        fixed =
          <<2::16-little, 0x3FF::32-little, 1024::32-little,
            1_048_576::32-little, 16_777_216::32-little, 10_000::32-little,
            1024::32-little, 16_777_216::32-little, 262_144::32-little,
            1, 3, 0, 0, 7::64-little, 86_400_000::32-little>>

        reply(0x00, fixed)

      0x02 ->
        case :ets.lookup(store, key) do
          [{^key, v}] -> reply(0x01, v)
          [] -> reply(0x04)
        end

      0x03 ->
        :ets.insert(store, {key, args})
        reply(0x00)

      0x05 ->
        n = :ets.update_counter(store, key, 1, {key, 0})
        reply(0x02, <<n::64-little-signed>>)

      0x13 ->
        :ets.insert(subs, {key, sock})
        reply(0x00)

      0x12 ->
        seq = :ets.update_counter(store, {:seq, key}, 1, {{:seq, key}, 0})

        push =
          reply(
            0x08,
            <<byte_size(key)::16-little, key::binary, 0::16-little,
              seq::64-little, 7::64-little, args::binary>>
          )

        delivered =
          subs
          |> :ets.lookup(key)
          |> Enum.count(fn {_, s} -> :gen_tcp.send(s, push) == :ok end)

        reply(0x02, <<delivered::64-little-signed>>)

      0x17 ->
        reply(0x09, batch_slots(sock, store, subs, frame.body, []))

      _ ->
        reply(0x00)
    end
  end

  defp batch_slots(_sock, _store, _subs, "", acc),
    do: acc |> Enum.reverse() |> IO.iodata_to_binary()

  defp batch_slots(sock, store, subs, bin, acc) do
    {:ok, frame, rest} = :beat_v2.parse_frame(bin)
    out = handle(sock, store, subs, frame)
    acc = if Bitwise.band(frame.flags, 0x01) != 0, do: acc, else: [out | acc]
    batch_slots(sock, store, subs, rest, acc)
  end
end

defmodule Raw do
  def connect(host, port) do
    {:ok, sock} =
      :gen_tcp.connect(String.to_charlist(host), port,
        [:binary, packet: :raw, active: false, nodelay: true], 10_000)

    :gen_tcp.send(sock, :beat_v2.encode_frame(0x00, "", :beat_v2.hello_body(%{})))
    {_v, buf} = read_reply(sock, "")
    {sock, buf}
  end

  def read_reply(sock, buf) do
    case buf do
      <<type, flags, _hint::16-little, blen::32-little, rest::binary>>
      when byte_size(rest) >= blen + Bitwise.bsr(Bitwise.band(flags, 2), 1) * 4 ->
        id_len = if Bitwise.band(flags, 2) == 0, do: 0, else: 4
        <<_id::binary-size(id_len), body0::binary-size(blen), tail::binary>> = rest

        body =
          if Bitwise.band(flags, 0x10) != 0 do
            <<ext_len::16-little, _::binary>> = body0
            binary_part(body0, ext_len, byte_size(body0) - ext_len)
          else
            body0
          end

        val =
          case {type, body} do
            {0, _} -> :ok
            {1, b} -> b
            {8, b} -> b
            {2, <<v::64-little-signed>>} -> v
            {3, <<0>>} -> false
            {3, <<1>>} -> true
            {9, b} -> decode_slots(b, [])
            _ -> nil
          end

        {val, tail}

      _ ->
        {:ok, chunk} = :gen_tcp.recv(sock, 0, 10_000)
        read_reply(sock, buf <> chunk)
    end
  end

  defp decode_slots("", acc), do: Enum.reverse(acc)

  defp decode_slots(<<type, flags, _hint::16-little, blen::32-little, rest::binary>>, acc) do
    id_len = if Bitwise.band(flags, 2) == 0, do: 0, else: 4
    <<_id::binary-size(id_len), body0::binary-size(blen), tail::binary>> = rest

    body =
      if Bitwise.band(flags, 0x10) != 0 do
        <<ext_len::16-little, _::binary>> = body0
        binary_part(body0, ext_len, byte_size(body0) - ext_len)
      else
        body0
      end

    val =
      case {type, body} do
        {0, _} -> :ok
        {1, b} -> b
        {2, <<v::64-little-signed>>} -> v
        {3, <<0>>} -> false
        {3, <<1>>} -> true
        _ -> nil
      end

    decode_slots(tail, [val | acc])
  end
end

defmodule Bench do
  def measure(ops, fun) do
    {cpu0, _} = :erlang.statistics(:runtime)
    t0 = System.monotonic_time(:microsecond)

    lat =
      try do
        fun.()
      rescue
        e ->
          IO.puts("  ERROR #{inspect(e)}")
          []
      end

    dt = System.monotonic_time(:microsecond) - t0
    {cpu1, _} = :erlang.statistics(:runtime)
    sorted = Enum.sort(lat)

    p = fn q ->
      if sorted == [],
        do: 0,
        else: Enum.at(sorted, max(0, round(length(sorted) * q) - 1))
    end

    %{
      ops_s: ops * 1_000_000 / max(dt, 1),
      p50: p.(0.5),
      p99: p.(0.99),
      cpu_ms: cpu1 - cpu0,
      mem_mb: :erlang.memory(:total) / 1_048_576,
      errors: if(lat == [], do: 1, else: 0)
    }
  end

  def report(name, r) do
    IO.puts(
      "#{String.pad_trailing(name, 28)} #{round(r.ops_s)} ops/s  " <>
        "p50 #{round(r.p50)}us p99 #{round(r.p99)}us  cpu #{r.cpu_ms}ms " <>
        "mem #{round(r.mem_mb)}MB errors #{r.errors}"
    )
  end

  def pair(name, ops, sdk_fn, raw_fn) do
    results =
      for rep <- 1..3 do
        order =
          if rem(rep, 2) == 1,
            do: [sdk: sdk_fn, raw: raw_fn],
            else: [raw: raw_fn, sdk: sdk_fn]

        Map.new(order, fn {k, f} -> {k, measure(ops, f)} end)
      end

    median = fn key ->
      results |> Enum.map(& &1[key]) |> Enum.sort_by(& &1.ops_s) |> Enum.at(1)
    end

    s = median.(:sdk)
    r = median.(:raw)
    report("sdk #{name}", s)
    report("raw v2 #{name}", r)
    win = s.ops_s > r.ops_s and s.errors == 0
    IO.puts("  -> #{if win, do: "WIN", else: "LOSS"} #{Float.round(s.ops_s / r.ops_s, 2)}x raw")
    if win, do: 1, else: 0
  end
end

{host, port} =
  case System.get_env("BEAT_V2_ADDR") do
    nil -> {"127.0.0.1", BenchMock.start()}
    addr -> [h, p] = String.split(addr, ":", parts: 2); {h, String.to_integer(p)}
  end

IO.puts(
  "BEAT v2 Elixir bench, #{ops} ops/workload, value 16B, " <>
    "server=#{System.get_env("BEAT_V2_ADDR") || "in-VM mock (loopback)"}, 3 reps alternating, median"
)

{:ok, seed} = Beat.V2.connect(host: host, port: port, timeout: 30_000)
{:ok, :ok} = Beat.V2.set(seed, "bench:k", val)
Beat.V2.close(seed)

get_f = :beat_v2.encode_frame(0x02, "bench:k", "")
set_f = :beat_v2.encode_frame(0x03, "bench:k", val)
incr_f = :beat_v2.encode_frame(0x05, "bench:ctr", "")
pub_f = :beat_v2.encode_frame(0x12, "bench:chan", val)
sub_f = :beat_v2.encode_frame(0x13, "bench:chan", "")

sdk_seq = fn kind ->
  fn ->
    {:ok, c} = Beat.V2.connect(host: host, port: port, timeout: 30_000)

    lat =
      Enum.reduce(1..ops, [], fn i, acc ->
        t = System.monotonic_time(:microsecond)

        case if(kind == 3, do: rem(i, 3), else: kind) do
          0 -> {:ok, _} = Beat.V2.get(c, "bench:k")
          1 -> {:ok, :ok} = Beat.V2.set(c, "bench:k", val)
          2 -> {:ok, _} = Beat.V2.incr(c, "bench:ctr")
        end

        if rem(i, 10) == 0,
          do: [System.monotonic_time(:microsecond) - t | acc],
          else: acc
      end)

    Beat.V2.close(c)
    lat
  end
end

raw_seq = fn kind ->
  fn ->
    {sock, buf0} = Raw.connect(host, port)

    {lat, _} =
      Enum.reduce(1..ops, {[], buf0}, fn i, {acc, buf} ->
        t = System.monotonic_time(:microsecond)

        frame =
          case if(kind == 3, do: rem(i, 3), else: kind) do
            0 -> get_f
            1 -> set_f
            2 -> incr_f
          end

        :gen_tcp.send(sock, frame)
        {_v, buf2} = Raw.read_reply(sock, buf)

        acc =
          if rem(i, 10) == 0,
            do: [System.monotonic_time(:microsecond) - t | acc],
            else: acc

        {acc, buf2}
      end)

    :gen_tcp.close(sock)
    lat
  end
end

cmds_for = fn depth ->
  Enum.map(1..depth, fn i ->
    if rem(i, 2) == 0, do: {:get, "bench:k"}, else: {:set, "bench:k", val}
  end)
end

pipe_wire = fn depth ->
  1..depth
  |> Enum.map(fn i -> if rem(i, 2) == 0, do: get_f, else: set_f end)
  |> IO.iodata_to_binary()
end

wins =
  Bench.pair("seqGET", ops, sdk_seq.(0), raw_seq.(0)) +
    Bench.pair("seqSET", ops, sdk_seq.(1), raw_seq.(1)) +
    Bench.pair("seqINCR", ops, sdk_seq.(2), raw_seq.(2)) +
    Bench.pair("mixed", ops, sdk_seq.(3), raw_seq.(3))

wins =
  wins +
    Enum.sum(
      for depth <- [10, 100] do
        Bench.pair(
          "pipe#{depth}",
          ops,
          fn ->
            {:ok, c} = Beat.V2.connect(host: host, port: port, timeout: 30_000)
            cmds = cmds_for.(depth)

            lat =
              for _ <- 1..div(ops, depth) do
                t = System.monotonic_time(:microsecond)
                {:ok, _} = Beat.V2.pipeline(c, cmds)
                (System.monotonic_time(:microsecond) - t) / depth
              end

            Beat.V2.close(c)
            lat
          end,
          fn ->
            {sock, buf0} = Raw.connect(host, port)
            wire = pipe_wire.(depth)

            {lat, _} =
              Enum.reduce(1..div(ops, depth), {[], buf0}, fn _, {acc, buf} ->
                t = System.monotonic_time(:microsecond)
                :gen_tcp.send(sock, wire)

                buf2 =
                  Enum.reduce(1..depth, buf, fn _, b ->
                    {_v, b2} = Raw.read_reply(sock, b)
                    b2
                  end)

                {[(System.monotonic_time(:microsecond) - t) / depth | acc], buf2}
              end)

            :gen_tcp.close(sock)
            lat
          end
        )
      end
    )

wins =
  wins +
    Bench.pair(
      "batch100",
      ops,
      fn ->
        {:ok, c} = Beat.V2.connect(host: host, port: port, timeout: 30_000)
        cmds = cmds_for.(100)

        lat =
          for _ <- 1..div(ops, 100) do
            t = System.monotonic_time(:microsecond)
            {:ok, _} = Beat.V2.batch(c, cmds)
            (System.monotonic_time(:microsecond) - t) / 100
          end

        Beat.V2.close(c)
        lat
      end,
      fn ->
        {sock, buf0} = Raw.connect(host, port)
        wire = :beat_v2.encode_frame(0x17, "", pipe_wire.(100))

        {lat, _} =
          Enum.reduce(1..div(ops, 100), {[], buf0}, fn _, {acc, buf} ->
            t = System.monotonic_time(:microsecond)
            :gen_tcp.send(sock, wire)
            {_v, buf2} = Raw.read_reply(sock, buf)
            {[(System.monotonic_time(:microsecond) - t) / 100 | acc], buf2}
          end)

        :gen_tcp.close(sock)
        lat
      end
    )

wins =
  wins +
    Bench.pair(
      "concurrent",
      ops,
      fn ->
        per = div(ops, 8)

        1..8
        |> Enum.map(fn _ ->
          Task.async(fn ->
            {:ok, c} = Beat.V2.connect(host: host, port: port, timeout: 30_000)

            Enum.each(1..per, fn i ->
              if rem(i, 2) == 0,
                do: Beat.V2.get(c, "bench:k"),
                else: Beat.V2.set(c, "bench:k", val)
            end)

            Beat.V2.close(c)
          end)
        end)
        |> Enum.each(&Task.await(&1, 60_000))

        [0]
      end,
      fn ->
        per = div(ops, 8)

        1..8
        |> Enum.map(fn _ ->
          Task.async(fn ->
            {sock, buf0} = Raw.connect(host, port)

            Enum.reduce(1..per, buf0, fn i, buf ->
              :gen_tcp.send(sock, if(rem(i, 2) == 0, do: get_f, else: set_f))
              {_v, buf2} = Raw.read_reply(sock, buf)
              buf2
            end)

            :gen_tcp.close(sock)
          end)
        end)
        |> Enum.each(&Task.await(&1, 60_000))

        [0]
      end
    )

wins =
  wins +
    Bench.pair(
      "pool",
      ops,
      fn ->
        {:ok, pool} =
          Beat.V2.Pool.start_link(host: host, port: port, timeout: 30_000, size: 8)

        per = div(ops, 32)

        1..32
        |> Enum.map(fn _ ->
          Task.async(fn ->
            Enum.each(1..per, fn i ->
              Beat.V2.Pool.with_client(pool, fn c ->
                if rem(i, 2) == 0,
                  do: Beat.V2.get(c, "bench:k"),
                  else: Beat.V2.set(c, "bench:k", val)
              end)
            end)
          end)
        end)
        |> Enum.each(&Task.await(&1, 60_000))

        Beat.V2.Pool.stop(pool)
        [0]
      end,
      fn ->
        # 8 raw connections behind a blocking queue process; 32 borrow.
        queue =
          spawn(fn ->
            conns = Enum.map(1..8, fn _ -> Raw.connect(host, port) end)

            loop = fn loop, conns ->
              receive do
                {:take, from} ->
                  case conns do
                    [c | rest] ->
                      send(from, {:conn, c})
                      loop.(loop, rest)

                    [] ->
                      receive do
                        {:give, c} -> send(from, {:conn, c})
                      end

                      loop.(loop, [])
                  end

                {:give, c} ->
                  loop.(loop, [c | conns])

                :stop ->
                  Enum.each(conns, fn {sock, _} -> :gen_tcp.close(sock) end)
              end
            end

            loop.(loop, conns)
          end)

        per = div(ops, 32)

        1..32
        |> Enum.map(fn _ ->
          Task.async(fn ->
            Enum.each(1..per, fn i ->
              send(queue, {:take, self()})

              {sock, buf} =
                receive do
                  {:conn, c} -> c
                end

              :gen_tcp.send(sock, if(rem(i, 2) == 0, do: get_f, else: set_f))
              {_v, buf2} = Raw.read_reply(sock, buf)
              send(queue, {:give, {sock, buf2}})
            end)
          end)
        end)
        |> Enum.each(&Task.await(&1, 60_000))

        send(queue, :stop)
        [0]
      end
    )

wins =
  wins +
    Bench.pair(
      "pubsub",
      ops,
      fn ->
        parent = self()

        # Client state is process-affine: reader owns the sub connection.
        reader =
          Task.async(fn ->
            {:ok, sub} = Beat.V2.connect(host: host, port: port, timeout: 30_000)
            {:ok, :ok} = Beat.V2.subscribe(sub, "bench:chan")
            send(parent, :ready)
            Enum.each(1..ops, fn _ -> Beat.V2.recv_push(sub, 30_000) end)
            Beat.V2.close(sub)
          end)

        receive do
          :ready -> :ok
        end

        {:ok, pub} = Beat.V2.connect(host: host, port: port, timeout: 30_000)

        lat =
          Enum.reduce(1..ops, [], fn i, acc ->
            t = System.monotonic_time(:microsecond)
            {:ok, _} = Beat.V2.publish(pub, "bench:chan", val)

            if rem(i, 10) == 0,
              do: [System.monotonic_time(:microsecond) - t | acc],
              else: acc
          end)

        Task.await(reader, 60_000)
        Beat.V2.close(pub)
        lat
      end,
      fn ->
        {sub_sock, sub_buf} = Raw.connect(host, port)
        :gen_tcp.send(sub_sock, sub_f)
        {_v, sub_buf2} = Raw.read_reply(sub_sock, sub_buf)
        {pub_sock, pub_buf} = Raw.connect(host, port)

        reader =
          Task.async(fn ->
            Enum.reduce(1..ops, sub_buf2, fn _, buf ->
              {_v, buf2} = Raw.read_reply(sub_sock, buf)
              buf2
            end)
          end)

        {lat, _} =
          Enum.reduce(1..ops, {[], pub_buf}, fn i, {acc, buf} ->
            t = System.monotonic_time(:microsecond)
            :gen_tcp.send(pub_sock, pub_f)
            {_v, buf2} = Raw.read_reply(pub_sock, buf)

            acc =
              if rem(i, 10) == 0,
                do: [System.monotonic_time(:microsecond) - t | acc],
                else: acc

            {acc, buf2}
          end)

        Task.await(reader, 60_000)
        :gen_tcp.close(pub_sock)
        :gen_tcp.close(sub_sock)
        lat
      end
    )

IO.puts("WINS #{wins}/10")
