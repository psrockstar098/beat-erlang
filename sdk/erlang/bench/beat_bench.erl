%%% Raw gen_tcp vs Beat SDK benchmark.
%%%
%%% Raw side is competent hand-written Erlang: same socket options,
%%% prebuilt line binaries, buffered recv, minimal reply check
%%% (prefix / newline count) -- the way you'd write it without an
%%% SDK. SDK side uses the public typed API.
%%%
%%% Paired mode: interleaved bursts alternating order, so load drift
%%% on a shared box hits both sides equally. Report is SDK overhead
%%% % (negative = SDK faster).
%%%
%%% Ramp mode: N concurrent worker processes, each with its own
%%% connection, mixed SET/GET/INCR single ops; held/errors/ops-s/
%%% p50/p99/client memory per conn. Levels are capped by the box fd
%%% limit (client+server share it); see sdk/erlang/README.md.
%%%
%%%   BEAT_ADDR=127.0.0.1:5555 make bench        %% paired
%%%   BEAT_ADDR=127.0.0.1:5555 make bench-ramp   %% ramp
-module(beat_bench).
-export([main/1]).

main(Args) ->
    {Host, Port} = addr(),
    Mode = case Args of [M] when is_atom(M) -> atom_to_list(M); [M] -> M; _ -> "paired" end,
    io:format("beat erlang bench: ~s:~p mode=~s schedulers=~p~n",
              [Host, Port, Mode, erlang:system_info(schedulers_online)]),
    case Mode of
        "paired" -> paired(Host, Port);
        "ramp" -> ramp(Host, Port);
        "all" -> paired(Host, Port), ramp(Host, Port)
    end,
    halt(0).

addr() ->
    case os:getenv("BEAT_ADDR") of
        false -> {"127.0.0.1", 5555};
        S -> [H, P] = string:split(S, ":", trailing), {H, list_to_integer(P)}
    end.

%%%===================================================================
%%% Paired single-connection workloads
%%%===================================================================

paired(Host, Port) ->
    Rounds = env_int("BENCH_ROUNDS", 10),
    Burst = env_int("BENCH_BURST", 2000),
    Workloads = [ping, get_hit, get_miss, set, del_pair, incr_same,
                 incr_distinct, addset, hasset, mixed, pipe10, pipe100],
    io:format("| Workload | Raw ops/s | SDK ops/s | SDK overhead % |~n"),
    io:format("|---|---:|---:|---:|~n"),
    [paired_one(W, Host, Port, Rounds, Burst) || W <- Workloads],
    ok.

paired_one(W, Host, Port, Rounds, Burst) ->
    {ok, Raw} = raw_connect(Host, Port),
    {ok, Sdk} = beat:connect(#{host => Host, port => Port, timeout => 30000}),
    setup(W, Raw, Sdk),
    %% warmup
    _ = run_raw(W, Raw, 200), _ = run_sdk(W, Sdk, 200),
    {RawUs, SdkUs} = paired_rounds(W, Raw, Sdk, Rounds, Burst, 0, 0),
    Ops = Rounds * Burst * ops_per_iter(W),
    RawRate = Ops * 1000000 div max(1, RawUs),
    SdkRate = Ops * 1000000 div max(1, SdkUs),
    Overhead = (SdkUs - RawUs) * 100.0 / RawUs,
    io:format("| ~s | ~p | ~p | ~.1f% |~n", [W, RawRate, SdkRate, Overhead]),
    raw_close(Raw), beat:close(Sdk).

paired_rounds(_W, _Raw, _Sdk, 0, _Burst, RawUs, SdkUs) -> {RawUs, SdkUs};
paired_rounds(W, Raw, Sdk, N, Burst, RawUs, SdkUs) ->
    {R1, S1} = case N rem 2 of
                   0 ->
                       T0 = now_us(), run_raw(W, Raw, Burst), T1 = now_us(),
                       run_sdk(W, Sdk, Burst), T2 = now_us(),
                       {T1 - T0, T2 - T1};
                   1 ->
                       T0 = now_us(), run_sdk(W, Sdk, Burst), T1 = now_us(),
                       run_raw(W, Raw, Burst), T2 = now_us(),
                       {T2 - T1, T1 - T0}
               end,
    paired_rounds(W, Raw, Sdk, N - 1, Burst, RawUs + R1, SdkUs + S1).

ops_per_iter(pipe10) -> 10;
ops_per_iter(pipe100) -> 100;
ops_per_iter(del_pair) -> 2;
ops_per_iter(mixed) -> 5;
ops_per_iter(_) -> 1.

setup(W, Raw, Sdk) ->
    raw_cmd(Raw, <<"SET bench:get hit\n">>),
    raw_cmd(Raw, <<"ADDSET bench:set m1\n">>),
    ok = beat:set(Sdk, <<"bench:get">>, <<"hit">>),
    ok = beat:addset(Sdk, <<"bench:set">>, <<"m1">>),
    _ = W, ok.

%% --- raw side: prebuilt lines, buffered line reader, prefix check
raw_connect(Host, Port) ->
    {ok, Sock} = gen_tcp:connect(Host, Port,
                                 [binary, {packet, raw}, {active, false},
                                  {nodelay, true}, {buffer, 131072},
                                  {recbuf, 131072}, {sndbuf, 131072}], 5000),
    put(raw_buf, <<>>),
    {ok, Sock}.

raw_close(Sock) -> gen_tcp:close(Sock).

raw_cmd(Sock, Line) ->
    ok = gen_tcp:send(Sock, Line),
    raw_line(Sock).

raw_line(Sock) ->
    Buf = get(raw_buf),
    case binary:match(Buf, <<"\n">>) of
        {Pos, 1} ->
            <<Line:Pos/binary, "\n", Rest/binary>> = Buf,
            put(raw_buf, Rest),
            Line;
        nomatch ->
            {ok, Data} = gen_tcp:recv(Sock, 0, 30000),
            put(raw_buf, <<Buf/binary, Data/binary>>),
            raw_line(Sock)
    end.

%% Raw pipeline: one send, count newlines, check no -ERR.
raw_pipe(Sock, Io, N) ->
    ok = gen_tcp:send(Sock, Io),
    raw_count_lines(Sock, N).

raw_count_lines(_Sock, 0) -> ok;
raw_count_lines(Sock, N) ->
    Buf = get(raw_buf),
    Lines = length(binary:matches(Buf, <<"\n">>)),
    case Lines >= N of
        true ->
            %% consume exactly N lines
            put(raw_buf, drop_lines(Buf, N)),
            ok;
        false ->
            {ok, Data} = gen_tcp:recv(Sock, 0, 30000),
            put(raw_buf, <<Buf/binary, Data/binary>>),
            raw_count_lines(Sock, N)
    end.

drop_lines(Bin, 0) -> Bin;
drop_lines(Bin, N) ->
    {Pos, 1} = binary:match(Bin, <<"\n">>),
    <<_:Pos/binary, "\n", Rest/binary>> = Bin,
    drop_lines(Rest, N - 1).

run_raw(W, Sock, N) -> run_raw(W, Sock, N, 0).
run_raw(_W, _Sock, 0, _I) -> ok;
run_raw(ping, Sock, N, I) ->
    <<"+PONG">> = raw_cmd(Sock, <<"PING\n">>), run_raw(ping, Sock, N - 1, I + 1);
run_raw(get_hit, Sock, N, I) ->
    <<"$hit">> = raw_cmd(Sock, <<"GET bench:get\n">>), run_raw(get_hit, Sock, N - 1, I + 1);
run_raw(get_miss, Sock, N, I) ->
    <<"$-1">> = raw_cmd(Sock, <<"GET bench:miss\n">>), run_raw(get_miss, Sock, N - 1, I + 1);
run_raw(set, Sock, N, I) ->
    <<"+OK">> = raw_cmd(Sock, <<"SET bench:setk v\n">>), run_raw(set, Sock, N - 1, I + 1);
run_raw(del_pair, Sock, N, I) ->
    <<"+OK">> = raw_cmd(Sock, <<"SET bench:del v\n">>),
    <<":1">> = raw_cmd(Sock, <<"DEL bench:del\n">>),
    run_raw(del_pair, Sock, N - 1, I + 1);
run_raw(incr_same, Sock, N, I) ->
    <<":", _/binary>> = raw_cmd(Sock, <<"INCR bench:ctr\n">>),
    run_raw(incr_same, Sock, N - 1, I + 1);
run_raw(incr_distinct, Sock, N, I) ->
    Line = iolist_to_binary([<<"INCR bench:ctr:">>, integer_to_binary(I), <<"\n">>]),
    <<":", _/binary>> = raw_cmd(Sock, Line),
    run_raw(incr_distinct, Sock, N - 1, I + 1);
run_raw(addset, Sock, N, I) ->
    <<"+OK">> = raw_cmd(Sock, <<"ADDSET bench:set m1\n">>),
    run_raw(addset, Sock, N - 1, I + 1);
run_raw(hasset, Sock, N, I) ->
    <<":1">> = raw_cmd(Sock, <<"HASSET bench:set m1\n">>),
    run_raw(hasset, Sock, N - 1, I + 1);
run_raw(mixed, Sock, N, I) ->
    <<"+OK">> = raw_cmd(Sock, <<"SET bench:mix v\n">>),
    <<"$v">> = raw_cmd(Sock, <<"GET bench:mix\n">>),
    <<":", _/binary>> = raw_cmd(Sock, <<"INCR bench:mixctr\n">>),
    <<"+OK">> = raw_cmd(Sock, <<"ADDSET bench:mixset m\n">>),
    <<":1">> = raw_cmd(Sock, <<"HASSET bench:mixset m\n">>),
    run_raw(mixed, Sock, N - 1, I + 1);
run_raw(pipe10, Sock, N, I) ->
    raw_pipe(Sock, pipe_io(10), 10), run_raw(pipe10, Sock, N - 1, I + 1);
run_raw(pipe100, Sock, N, I) ->
    raw_pipe(Sock, pipe_io(100), 100), run_raw(pipe100, Sock, N - 1, I + 1).

pipe_io(N) -> lists:duplicate(N, <<"GET bench:get\n">>).

%% --- SDK side: public typed API
run_sdk(W, C, N) -> run_sdk(W, C, N, 0).
run_sdk(_W, _C, 0, _I) -> ok;
run_sdk(ping, C, N, I) -> ok = beat:ping(C), run_sdk(ping, C, N - 1, I + 1);
run_sdk(get_hit, C, N, I) ->
    {ok, <<"hit">>} = beat:get(C, <<"bench:get">>), run_sdk(get_hit, C, N - 1, I + 1);
run_sdk(get_miss, C, N, I) ->
    {ok, undefined} = beat:get(C, <<"bench:miss">>), run_sdk(get_miss, C, N - 1, I + 1);
run_sdk(set, C, N, I) ->
    ok = beat:set(C, <<"bench:setk">>, <<"v">>), run_sdk(set, C, N - 1, I + 1);
run_sdk(del_pair, C, N, I) ->
    ok = beat:set(C, <<"bench:del">>, <<"v">>),
    {ok, true} = beat:del(C, <<"bench:del">>),
    run_sdk(del_pair, C, N - 1, I + 1);
run_sdk(incr_same, C, N, I) ->
    {ok, _} = beat:incr(C, <<"bench:ctr">>), run_sdk(incr_same, C, N - 1, I + 1);
run_sdk(incr_distinct, C, N, I) ->
    K = iolist_to_binary([<<"bench:ctr:">>, integer_to_binary(I)]),
    {ok, _} = beat:incr(C, K), run_sdk(incr_distinct, C, N - 1, I + 1);
run_sdk(addset, C, N, I) ->
    ok = beat:addset(C, <<"bench:set">>, <<"m1">>), run_sdk(addset, C, N - 1, I + 1);
run_sdk(hasset, C, N, I) ->
    {ok, true} = beat:hasset(C, <<"bench:set">>, <<"m1">>),
    run_sdk(hasset, C, N - 1, I + 1);
run_sdk(mixed, C, N, I) ->
    ok = beat:set(C, <<"bench:mix">>, <<"v">>),
    {ok, <<"v">>} = beat:get(C, <<"bench:mix">>),
    {ok, _} = beat:incr(C, <<"bench:mixctr">>),
    ok = beat:addset(C, <<"bench:mixset">>, <<"m">>),
    {ok, true} = beat:hasset(C, <<"bench:mixset">>, <<"m">>),
    run_sdk(mixed, C, N - 1, I + 1);
run_sdk(pipe10, C, N, I) ->
    {ok, Rs} = beat:pipeline(C, lists:duplicate(10, {get, <<"bench:get">>})),
    10 = length(Rs), run_sdk(pipe10, C, N - 1, I + 1);
run_sdk(pipe100, C, N, I) ->
    {ok, Rs} = beat:pipeline(C, lists:duplicate(100, {get, <<"bench:get">>})),
    100 = length(Rs), run_sdk(pipe100, C, N - 1, I + 1).

%%%===================================================================
%%% Concurrent ramp: raw vs SDK at each level
%%%===================================================================

ramp(Host, Port) ->
    Levels = case os:getenv("BENCH_LEVELS") of
                 false -> [100, 500, 1000, 1500];
                 S -> [list_to_integer(X) || X <- string:split(S, ",", all)]
             end,
    OpsPerWorker = env_int("BENCH_RAMP_OPS", 100),
    io:format("| Conns | Side | Held | Errors | Ops/s | p50 | p99 | "
              "Client mem MB | B/conn |~n"),
    io:format("|---:|---|---:|---:|---:|---|---|---:|---:|~n"),
    [begin ramp_level(raw, Host, Port, L, OpsPerWorker),
           ramp_level(sdk, Host, Port, L, OpsPerWorker) end || L <- Levels],
    ok.

ramp_level(Side, Host, Port, Level, OpsPerWorker) ->
    Parent = self(),
    Mem0 = erlang:memory(total),
    Workers = [spawn(fun() -> ramp_worker(Side, Host, Port, Idx,
                                          OpsPerWorker, Parent) end)
               || Idx <- lists:seq(1, Level)],
    Held = collect_ready(Level, 0),
    Mem1 = erlang:memory(total),
    T0 = now_us(),
    [W ! go || W <- Workers],
    {Errors, Lat} = collect_done(Level, 0, []),
    ElapsedUs = now_us() - T0,
    TotalOps = Held * OpsPerWorker,
    Rate = case ElapsedUs of 0 -> 0; _ -> TotalOps * 1000000 div ElapsedUs end,
    Sorted = lists:sort(Lat),
    io:format("| ~p | ~s | ~p | ~p | ~p | ~s | ~s | ~.1f | ~p |~n",
              [Level, Side, Held, Errors, Rate,
               fmt_us(pct(Sorted, 50)), fmt_us(pct(Sorted, 99)),
               Mem1 / 1048576, max(0, (Mem1 - Mem0)) div max(1, Held)]),
    %% let sockets close before next level
    timer:sleep(300).

collect_ready(0, Held) -> Held;
collect_ready(N, Held) ->
    receive
        {ready, ok} -> collect_ready(N - 1, Held + 1);
        {ready, {error, _}} -> collect_ready(N - 1, Held)
    after 60000 -> Held
    end.

collect_done(0, Errors, Lat) -> {Errors, Lat};
collect_done(N, Errors, Lat) ->
    receive
        {done, E, L} -> collect_done(N - 1, Errors + E, L ++ Lat)
    after 180000 -> {Errors + N, Lat}
    end.

ramp_worker(Side, Host, Port, Idx, Ops, Parent) ->
    Key = iolist_to_binary([<<"ramp:">>, integer_to_binary(Idx)]),
    Conn = case Side of
               raw -> raw_connect(Host, Port);
               sdk -> beat:connect(#{host => Host, port => Port, timeout => 30000})
           end,
    case Conn of
        {ok, C} ->
            Parent ! {ready, ok},
            receive go -> ok after 60000 -> ok end,
            {Errors, Lat} = ramp_ops(Side, C, Key, Ops, 0, []),
            case Side of raw -> raw_close(C); sdk -> beat:close(C) end,
            Parent ! {done, Errors, Lat};
        {error, Reason} ->
            Parent ! {ready, {error, Reason}},
            Parent ! {done, 1, []}
    end.

ramp_ops(_Side, _C, _Key, 0, Errors, Lat) -> {Errors, Lat};
ramp_ops(Side, C, Key, N, Errors, Lat) ->
    T0 = now_us(),
    Result = case {Side, N rem 3} of
                 {raw, 0} -> raw_cmd(C, [<<"SET ">>, Key, <<" v\n">>]);
                 {raw, 1} -> raw_cmd(C, [<<"GET ">>, Key, <<"\n">>]);
                 {raw, 2} -> raw_cmd(C, [<<"INCR ">>, Key, <<":c\n">>]);
                 {sdk, 0} -> beat:set(C, Key, <<"v">>);
                 {sdk, 1} -> beat:get(C, Key);
                 {sdk, 2} -> beat:incr(C, <<Key/binary, ":c">>)
             end,
    Dt = now_us() - T0,
    Err = case Result of
              {error, _} -> 1;
              <<"-", _/binary>> -> 1;
              _ -> 0
          end,
    ramp_ops(Side, C, Key, N - 1, Errors + Err, [Dt | Lat]).

pct([], _P) -> 0;
pct(Sorted, P) ->
    Idx = max(1, round(length(Sorted) * P / 100)),
    lists:nth(min(Idx, length(Sorted)), Sorted).

fmt_us(Us) when Us < 1000 -> io_lib:format("~pus", [Us]);
fmt_us(Us) -> io_lib:format("~.1fms", [Us / 1000]).

now_us() -> erlang:monotonic_time(microsecond).

env_int(Name, Default) ->
    case os:getenv(Name) of
        false -> Default;
        S -> list_to_integer(S)
    end.
