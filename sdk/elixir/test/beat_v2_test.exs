defmodule BeatV2Test do
  use ExUnit.Case, async: false

  # BEAT v2.2.1 Elixir SDK tests: golden vectors via the Erlang codec,
  # minimal mock v2 server for wrapper ops, optional real server via
  # BEAT_V2_ADDR (skipped + stated when unset; no v2 server on
  # origin/main yet). The Erlang layer (:beat_v2) carries the full
  # spec suite in sdk/erlang/test/beat_v2_tests.erl.
  #
  #   mix test test/beat_v2_test.exs
  #   BEAT_V2_ADDR=127.0.0.1:5555 mix test test/beat_v2_test.exs

  defp hex(s), do: Base.decode16!(s, case: :lower)

  test "golden vectors (shared across lane-4 SDKs)" do
    assert hex("02000300030000006b6579") ==
             :beat_v2.encode_frame(0x02, "key", "")

    assert hex("03110100080000000600010100026b76") ==
             :beat_v2.encode_frame(
               0x03,
               "k",
               "v",
               true,
               :beat_v2.ext_block(%{durability: 2})
             )

    {:ok, frame, ""} =
      :beat_v2.parse_frame(
        hex(
          "00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300000807060504030201005c26054304000000000144040000001000"
        )
      )

    {:ok, hello} = :beat_v2.parse_hello_reply(frame.body)
    assert hello.proto == 2
    assert hello.features == 0x3FF
    assert hello.max_key == 1024
    assert hello.max_value == 1_048_576
    assert hello.server_epoch == 0x0102030405060708

    {:ok, err_frame, ""} =
      :beat_v2.parse_frame(
        hex("0700000018000000140002010b0001040002000000060100057061727469616c")
      )

    {:error, {:server, 20, :unavailable, :executed_partial, true, "partial", details}} =
      :beat_v2.decode_reply(err_frame)

    assert details.applied_count == 2
    assert details.outcome_bitmap == <<5>>
  end

  # ---- minimal mock v2 server (HELLO/GET/SET/INCR/BATCH/PUB/SUB) ----
  defp mock_start do
    {:ok, listen} =
      :gen_tcp.listen(0, [:binary, packet: :raw, active: false, reuseaddr: true, nodelay: true])

    {:ok, port} = :inet.port(listen)
    store = :ets.new(:mock_store, [:public, :set])
    subs = :ets.new(:mock_subs, [:public, :bag])
    spawn(fn -> accept_loop(listen, store, subs) end)
    port
  end

  defp accept_loop(listen, store, subs) do
    case :gen_tcp.accept(listen) do
      {:ok, sock} ->
        :inet.setopts(sock, nodelay: true)
        spawn(fn -> serve(sock, store, subs, "") end)
        accept_loop(listen, store, subs)

      {:error, _} ->
        :ok
    end
  end

  defp reply(type, body),
    do: <<type, 0, 0::16-little, byte_size(body)::32-little, body::binary>>

  defp serve(sock, store, subs, buf) do
    case :beat_v2.parse_frame(buf) do
      {:ok, frame, rest} ->
        out = handle(sock, store, subs, frame)
        # QUIET (flag bit0): no reply [spec 5]
        unless Bitwise.band(frame.flags, 0x01) != 0,
          do: :gen_tcp.send(sock, out)

        if frame.type == 0x1A do
          :gen_tcp.close(sock)
        else
          serve(sock, store, subs, rest)
        end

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
          <<2::16-little, 0x3FF::32-little, 1024::32-little, 1_048_576::32-little,
            16_777_216::32-little, 10_000::32-little, 1024::32-little,
            16_777_216::32-little, 262_144::32-little, 1, 3, 0, 0, 7::64-little,
            86_400_000::32-little>>

        reply(0x00, fixed)

      0x01 ->
        if args == "", do: reply(0x00, ""), else: reply(0x01, args)

      0x02 ->
        case :ets.lookup(store, key) do
          [{^key, v}] -> reply(0x01, v)
          [] -> reply(0x04, "")
        end

      0x03 ->
        :ets.insert(store, {key, args})
        reply(0x00, "")

      0x05 ->
        n = :ets.update_counter(store, key, 1, {key, 0})
        reply(0x02, <<n::64-little-signed>>)

      0x12 ->
        targets = :ets.lookup(subs, key) |> Enum.map(fn {_, s} -> s end)

        push =
          reply(
            0x08,
            <<byte_size(key)::16-little, key::binary, 0::16-little, 1::64-little,
              7::64-little, args::binary>>
          )

        Enum.each(targets, &:gen_tcp.send(&1, push))
        reply(0x02, <<length(targets)::64-little-signed>>)

      0x13 ->
        :ets.insert(subs, {key, sock})
        reply(0x00, "")

      0x15 ->
        :ets.delete_object(subs, {key, sock})
        reply(0x00, "")

      0x17 ->
        reply(0x09, batch_slots(sock, store, subs, frame.body, []))

      0x1A ->
        reply(0x00, "")

      _ ->
        reply(0x00, "")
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

  test "wrapper ops against mock" do
    port = mock_start()
    {:ok, c} = Beat.V2.connect(host: "127.0.0.1", port: port)
    assert Beat.V2.protocol_version(c) == 2
    assert Beat.V2.hello(c).max_key == 1024
    assert {:ok, :ok} = Beat.V2.set(c, "k", "v")
    assert {:ok, "v"} = Beat.V2.get(c, "k")
    assert {:ok, nil} = Beat.V2.get(c, "missing")
    assert {:ok, 1} = Beat.V2.incr(c, "n")
    assert {:ok, [:ok, "1", 2]} =
             Beat.V2.batch(c, [{:set, "a", "1"}, {:get, "a"}, {:incr, "n"}])

    assert {:ok, ["1", :ok]} =
             Beat.V2.pipeline(c, [{:get, "a"}, {:set, "b", "2"}])

    assert {:error, {:invalid, _}} = Beat.V2.get(c, "k", quiet: true)
    assert {:ok, :quiet} = Beat.V2.set(c, "q", "qv", quiet: true)
    assert {:ok, "qv"} = Beat.V2.get(c, "q")
    :ok = Beat.V2.close(c)
  end

  test "pub/sub + pool against mock" do
    port = mock_start()
    {:ok, sub} = Beat.V2.connect(host: "127.0.0.1", port: port)
    {:ok, pub} = Beat.V2.connect(host: "127.0.0.1", port: port)
    assert {:ok, :ok} = Beat.V2.subscribe(sub, "news")
    assert {:ok, 1} = Beat.V2.publish(pub, "news", "hello")
    assert {:ok, push} = Beat.V2.recv_push(sub, 2_000)
    assert push.payload == "hello"
    assert push.seq == 1
    :ok = Beat.V2.close(sub)
    :ok = Beat.V2.close(pub)

    {:ok, pool} = Beat.V2.Pool.start_link(host: "127.0.0.1", port: port, size: 4)

    results =
      0..7
      |> Enum.map(fn i ->
        Task.async(fn ->
          Beat.V2.Pool.with_client(pool, fn c ->
            {:ok, :ok} = Beat.V2.set(c, "pool#{i}", "#{i}")
            Beat.V2.get(c, "pool#{i}")
          end)
        end)
      end)
      |> Enum.map(&Task.await/1)

    assert results == Enum.map(0..7, &{:ok, "#{&1}"})
    :ok = Beat.V2.Pool.stop(pool)
  end

  test "real v2 server (BEAT_V2_ADDR)" do
    case System.get_env("BEAT_V2_ADDR") do
      nil ->
        IO.puts(
          "skip real v2 server (BEAT_V2_ADDR unset; no v2 server on origin/main yet)"
        )

      addr ->
        [host, port] = String.split(addr, ":", parts: 2)
        {:ok, c} = Beat.V2.connect(host: host, port: String.to_integer(port))
        pfx = "exv2#{System.unique_integer([:positive])}"
        assert {:ok, :ok} = Beat.V2.set(c, "#{pfx}:k", "v")
        assert {:ok, "v"} = Beat.V2.get(c, "#{pfx}:k")
        assert {:ok, 1} = Beat.V2.incr(c, "#{pfx}:n")
        :ok = Beat.V2.close(c)
    end
  end
end
