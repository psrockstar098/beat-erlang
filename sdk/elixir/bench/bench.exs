# Elixir-side smoke bench vs raw :gen_tcp (the full paired/ramp
# harness is sdk/erlang/bench/beat_bench.erl; Elixir calls the same
# Erlang core, so this checks wrapper overhead is noise).
#   BEAT_ADDR=127.0.0.1:5555 mix run bench/bench.exs
[host, port] = String.split(System.get_env("BEAT_ADDR", "127.0.0.1:5555"), ":", parts: 2)
port = String.to_integer(port)
n = String.to_integer(System.get_env("BENCH_OPS", "5000"))

{:ok, raw} = :gen_tcp.connect(String.to_charlist(host), port,
  [:binary, packet: :raw, active: false, nodelay: true], 5_000)
raw_ping = fn raw_ping, left ->
  if left > 0 do
    :gen_tcp.send(raw, "PING\n")
    {:ok, "+PONG\n"} = :gen_tcp.recv(raw, 0, 30_000)
    raw_ping.(raw_ping, left - 1)
  end
end
{raw_us, _} = :timer.tc(fn -> raw_ping.(raw_ping, n) end)

{:ok, c} = Beat.connect(host: host, port: port, timeout: 30_000)
{sdk_us, _} = :timer.tc(fn -> for _ <- 1..n, do: :ok = Beat.ping(c) end)
Beat.close(c)
:gen_tcp.close(raw)

IO.puts("PING x#{n}: raw #{div(n * 1_000_000, raw_us)} ops/s, " <>
        "sdk #{div(n * 1_000_000, sdk_us)} ops/s, " <>
        "overhead #{Float.round((sdk_us - raw_us) * 100 / raw_us, 1)}%")
