%%% BEAT v2 Erlang bench: SDK vs raw hand-written v2 frame client,
%%% same run, 10 workloads (seqGET seqSET seqINCR mixed pipe10
%%% pipe100 batch100 concurrent pool pubsub). Raw collects values.
%%% In-VM mock server (loopback).
%%% No v2 server on origin/main yet: this measures client codec +
%%% loopback against a spec-faithful mock, NOT the real Zig server.
%%% Real server: BEAT_V2_ADDR=host:port (SDK + raw v2 only).
-module(beat_v2_bench).
-export([main/0, main/1]).

main() -> main([]).
main(_) ->
    Ops = case os:getenv("BENCH_OPS") of
              false -> 20000;
              S -> list_to_integer(S)
          end,
    MockPort = start_mocks(),
    {Host, Port} = case os:getenv("BEAT_V2_ADDR") of
                       false -> {"127.0.0.1", MockPort};
                       Addr ->
                           [H, P] = string:split(Addr, ":", all),
                           {H, list_to_integer(P)}
                   end,
    io:format("BEAT v2 Erlang bench, ~p ops/workload, value 16B, "
              "server=~s, 3 reps alternating, median~n",
              [Ops, case os:getenv("BEAT_V2_ADDR") of
                        false -> "in-VM mock (loopback)";
                        A -> A
                    end]),
    Val = binary:copy(<<"x">>, 16),
    {ok, Seed} = beat_v2:connect(#{host => Host, port => Port}),
    {ok, ok} = beat_v2:set(Seed, <<"bench:k">>, Val),
    ok = beat_v2:close(Seed),
    Opts = #{host => Host, port => Port},
    Wins = lists:sum([
        bench_pair("seqGET", Ops,
                   fun() -> sdk_seq(Opts, Val, Ops, 0) end,
                   fun() -> raw_seq(Host, Port, Val, Ops, 0) end),
        bench_pair("seqSET", Ops,
                   fun() -> sdk_seq(Opts, Val, Ops, 1) end,
                   fun() -> raw_seq(Host, Port, Val, Ops, 1) end),
        bench_pair("seqINCR", Ops,
                   fun() -> sdk_seq(Opts, Val, Ops, 2) end,
                   fun() -> raw_seq(Host, Port, Val, Ops, 2) end),
        bench_pair("mixed", Ops,
                   fun() -> sdk_seq(Opts, Val, Ops, 3) end,
                   fun() -> raw_seq(Host, Port, Val, Ops, 3) end),
        bench_pair("pipe10", Ops,
                   fun() -> sdk_pipeline(Opts, Val, Ops, 10) end,
                   fun() -> raw_pipeline(Host, Port, Val, Ops, 10) end),
        bench_pair("pipe100", Ops,
                   fun() -> sdk_pipeline(Opts, Val, Ops, 100) end,
                   fun() -> raw_pipeline(Host, Port, Val, Ops, 100) end),
        bench_pair("batch100", Ops,
                   fun() -> sdk_batch(Opts, Val, Ops, 100) end,
                   fun() -> raw_batch(Host, Port, Val, Ops, 100) end),
        bench_pair("concurrent", Ops,
                   fun() -> sdk_concurrent(Opts, Val, Ops) end,
                   fun() -> raw_concurrent(Host, Port, Val, Ops) end),
        bench_pair("pool", Ops,
                   fun() -> sdk_pool(Opts, Val, Ops) end,
                   fun() -> raw_pool(Host, Port, Val, Ops) end),
        bench_pair("pubsub", Ops,
                   fun() -> sdk_pubsub(Opts, Val, Ops) end,
                   fun() -> raw_pubsub(Host, Port, Val, Ops) end)
    ]),
    io:format("WINS ~p/10~n", [Wins]),
    halt(0).

%% ---- measurement: 3 reps, alternating order, median ops/s ----
bench_pair(Name, Ops, SdkFun, RawFun) ->
    Results = [begin
                   Order = case Rep rem 2 of
                               1 -> [{sdk, SdkFun}, {raw, RawFun}];
                               0 -> [{raw, RawFun}, {sdk, SdkFun}]
                           end,
                   [{K, measure(F, Ops)} || {K, F} <- Order]
               end || Rep <- lists:seq(1, 3)],
    Sdk = median([proplists:get_value(sdk, R) || R <- Results]),
    Raw = median([proplists:get_value(raw, R) || R <- Results]),
    report("sdk " ++ Name, Sdk),
    report("raw v2 " ++ Name, Raw),
    Win = maps:get(ops_s, Sdk) > maps:get(ops_s, Raw)
          andalso maps:get(errors, Sdk) =:= 0,
    io:format("  -> ~s ~.2fx raw~n",
              [case Win of true -> "WIN"; false -> "LOSS" end,
               maps:get(ops_s, Sdk) / maps:get(ops_s, Raw)]),
    case Win of true -> 1; false -> 0 end.

median(Results) ->
    Sorted = lists:sort(fun(A, B) ->
                                maps:get(ops_s, A) =< maps:get(ops_s, B)
                        end, Results),
    lists:nth(2, Sorted).

measure(Fun, Ops) ->
    {Cpu0, _} = statistics(runtime),
    T0 = erlang:monotonic_time(microsecond),
    Lat = try Fun()
          catch C:R ->
                  io:format("  ERROR ~p:~p~n", [C, R]),
                  []
          end,
    Dt = erlang:monotonic_time(microsecond) - T0,
    {Cpu1, _} = statistics(runtime),
    Sorted = lists:sort(Lat),
    P = fun(Q) ->
                case Sorted of
                    [] -> 0;
                    _ -> lists:nth(max(1, round(length(Sorted) * Q)), Sorted)
                end
        end,
    #{ops_s => Ops * 1000000 / max(Dt, 1), p50 => P(0.5), p99 => P(0.99),
      cpu_s => (Cpu1 - Cpu0) / 1000,
      rss_mb => erlang:memory(total) / 1048576,
      errors => case Lat of [] -> 1; _ -> 0 end}.

report(Name, R) ->
    io:format("~s ~p ops/s  p50 ~pus p99 ~pus  "
              "cpu ~pms mem ~pMB errors ~p~n",
              [Name, round(maps:get(ops_s, R)), round(maps:get(p50, R)),
               round(maps:get(p99, R)), round(maps:get(cpu_s, R) * 1000),
               round(maps:get(rss_mb, R)), maps:get(errors, R)]).

%% ---- SDK workloads ----
sdk_seq(Opts, Val, Ops, Kind) ->
    {ok, C} = beat_v2:connect(Opts),
    Lat = lists:foldl(
            fun(I, Acc) ->
                    T = erlang:monotonic_time(microsecond),
                    case case Kind of 3 -> I rem 3; _ -> Kind end of
                        0 -> {ok, _} = beat_v2:get(C, <<"bench:k">>);
                        1 -> {ok, ok} = beat_v2:set(C, <<"bench:k">>, Val);
                        2 -> {ok, _} = beat_v2:incr(C, <<"bench:ctr">>)
                    end,
                    case I rem 10 of
                        0 -> [erlang:monotonic_time(microsecond) - T | Acc];
                        _ -> Acc
                    end
            end, [], lists:seq(1, Ops)),
    ok = beat_v2:close(C),
    Lat.

sdk_pipeline(Opts, Val, Ops, Depth) ->
    {ok, C} = beat_v2:connect(Opts),
    Cmds = [case I rem 2 of
                0 -> {get, <<"bench:k">>};
                1 -> {set, <<"bench:k">>, Val}
            end || I <- lists:seq(1, Depth)],
    Lat = [begin
               T = erlang:monotonic_time(microsecond),
               {ok, _} = beat_v2:pipeline(C, Cmds),
               (erlang:monotonic_time(microsecond) - T) / Depth
           end || _ <- lists:seq(1, Ops div Depth)],
    ok = beat_v2:close(C),
    Lat.

sdk_batch(Opts, Val, Ops, Depth) ->
    {ok, C} = beat_v2:connect(Opts),
    Cmds = [case I rem 2 of
                0 -> {get, <<"bench:k">>};
                1 -> {set, <<"bench:k">>, Val}
            end || I <- lists:seq(1, Depth)],
    Lat = [begin
               T = erlang:monotonic_time(microsecond),
               {ok, _} = beat_v2:batch(C, Cmds),
               (erlang:monotonic_time(microsecond) - T) / Depth
           end || _ <- lists:seq(1, Ops div Depth)],
    ok = beat_v2:close(C),
    Lat.

sdk_concurrent(Opts, Val, Ops) ->
    Per = Ops div 8,
    Parent = self(),
    [spawn(fun() ->
                   {ok, C} = beat_v2:connect(Opts),
                   [case I rem 2 of
                        0 -> beat_v2:get(C, <<"bench:k">>);
                        1 -> beat_v2:set(C, <<"bench:k">>, Val)
                    end || I <- lists:seq(1, Per)],
                   beat_v2:close(C),
                   Parent ! done
           end) || _ <- lists:seq(1, 8)],
    [receive done -> ok end || _ <- lists:seq(1, 8)],
    [0].

sdk_pool(Opts, Val, Ops) ->
    {ok, Pool} = beat_v2_pool:start_link(Opts#{size => 8}),
    Per = Ops div 32,
    Parent = self(),
    [spawn(fun() ->
                   [beat_v2_pool:with_client(Pool, fun(C) ->
                        case I rem 2 of
                            0 -> beat_v2:get(C, <<"bench:k">>);
                            1 -> beat_v2:set(C, <<"bench:k">>, Val)
                        end
                    end) || I <- lists:seq(1, Per)],
                   Parent ! done
           end) || _ <- lists:seq(1, 32)],
    [receive done -> ok end || _ <- lists:seq(1, 32)],
    ok = beat_v2_pool:stop(Pool),
    [0].

sdk_pubsub(Opts, Val, Ops) ->
    Parent = self(),
    %% Client state is process-affine: reader owns the sub connection.
    spawn(fun() ->
                  {ok, Sub} = beat_v2:connect(Opts),
                  {ok, ok} = beat_v2:subscribe(Sub, <<"bench:chan">>),
                  Parent ! ready,
                  [beat_v2:recv_push(Sub, 30000) || _ <- lists:seq(1, Ops)],
                  beat_v2:close(Sub),
                  Parent ! done
          end),
    receive ready -> ok end,
    {ok, Pub} = beat_v2:connect(Opts),
    Lat = lists:foldl(
            fun(I, Acc) ->
                    T = erlang:monotonic_time(microsecond),
                    {ok, _} = beat_v2:publish(Pub, <<"bench:chan">>, Val),
                    case I rem 10 of
                        0 -> [erlang:monotonic_time(microsecond) - T | Acc];
                        _ -> Acc
                    end
            end, [], lists:seq(1, Ops)),
    receive done -> ok after 30000 -> ok end,
    beat_v2:close(Pub),
    Lat.

%% ---- raw v2 workloads (hand-written frames, minimal parse) ----
raw_connect(Host, Port) ->
    {ok, Sock} = gen_tcp:connect(Host, Port,
                                 [binary, {packet, raw}, {active, false},
                                  {nodelay, true}]),
    ok = gen_tcp:send(Sock, beat_v2:encode_frame(
                              16#00, <<>>, beat_v2:hello_body(#{}))),
    {ok, _Hello, Rest} = raw_read_reply(Sock, <<>>),
    {Sock, Rest}.

%% Collect the reply value like a real client.
raw_read_reply(Sock, Buf) ->
    case Buf of
        <<Type:8, Flags:8, _H:16/little, BodyLen:32/little, Rest/binary>>
          when byte_size(Rest) >= BodyLen + ((Flags band 2) bsr 1) * 4 ->
            IdLen = ((Flags band 2) bsr 1) * 4,
            <<_Id:IdLen/binary, Body0:BodyLen/binary, Tail/binary>> = Rest,
            Body = case Flags band 16#10 of
                       0 -> Body0;
                       _ ->
                           <<ExtLen:16/little, _/binary>> = Body0,
                           binary:part(Body0, ExtLen,
                                       byte_size(Body0) - ExtLen)
                   end,
            Val = case {Type, Body} of
                      {0, _} -> ok;
                      {1, B} -> B;
                      {8, B} -> B;
                      {2, <<V:64/little-signed>>} -> V;
                      {3, <<0>>} -> false;
                      {3, <<1>>} -> true;
                      {9, B} -> raw_decode_slots(B, []);
                      _ -> undefined
                  end,
            {ok, Val, Tail};
        _ ->
            {ok, Chunk} = gen_tcp:recv(Sock, 0, 10000),
            raw_read_reply(Sock, <<Buf/binary, Chunk/binary>>)
    end.

raw_decode_slots(<<>>, Acc) -> lists:reverse(Acc);
raw_decode_slots(<<Type:8, Flags:8, _H:16/little, BodyLen:32/little,
                   Rest/binary>>, Acc) ->
    IdLen = case Flags band 2 of 0 -> 0; _ -> 4 end,
    <<_Id:IdLen/binary, Body0:BodyLen/binary, Tail/binary>> = Rest,
    Body = case Flags band 16#10 of
               0 -> Body0;
               _ ->
                   <<ExtLen:16/little, _/binary>> = Body0,
                   binary:part(Body0, ExtLen, byte_size(Body0) - ExtLen)
           end,
    Val = case {Type, Body} of
              {0, _} -> ok;
              {1, B} -> B;
              {2, <<V:64/little-signed>>} -> V;
              {3, <<0>>} -> false;
              {3, <<1>>} -> true;
              _ -> undefined
          end,
    raw_decode_slots(Tail, [Val | Acc]).

raw_seq(Host, Port, Val, Ops, Kind) ->
    {Sock, Buf0} = raw_connect(Host, Port),
    GetF = beat_v2:encode_frame(16#02, <<"bench:k">>, <<>>),
    SetF = beat_v2:encode_frame(16#03, <<"bench:k">>, Val),
    IncrF = beat_v2:encode_frame(16#05, <<"bench:ctr">>, <<>>),
    {Lat, _} = lists:foldl(
                 fun(I, {Acc, Buf}) ->
                         T = erlang:monotonic_time(microsecond),
                         ok = gen_tcp:send(Sock, case case Kind of
                                                          3 -> I rem 3;
                                                          _ -> Kind
                                                      end of
                                                     0 -> GetF;
                                                     1 -> SetF;
                                                     2 -> IncrF
                                                 end),
                         {ok, _, Buf2} = raw_read_reply(Sock, Buf),
                         Acc2 = case I rem 10 of
                                    0 -> [erlang:monotonic_time(microsecond) - T | Acc];
                                    _ -> Acc
                                end,
                         {Acc2, Buf2}
                 end, {[], Buf0}, lists:seq(1, Ops)),
    gen_tcp:close(Sock),
    Lat.

raw_pipeline(Host, Port, Val, Ops, Depth) ->
    {Sock, Buf0} = raw_connect(Host, Port),
    GetF = beat_v2:encode_frame(16#02, <<"bench:k">>, <<>>),
    SetF = beat_v2:encode_frame(16#03, <<"bench:k">>, Val),
    Wire = iolist_to_binary([case I rem 2 of 0 -> GetF; 1 -> SetF end
                             || I <- lists:seq(1, Depth)]),
    {Lat, _} = lists:foldl(
                 fun(_, {Acc, Buf}) ->
                         T = erlang:monotonic_time(microsecond),
                         ok = gen_tcp:send(Sock, Wire),
                         Buf2 = raw_read_n(Sock, Buf, Depth),
                         {[(erlang:monotonic_time(microsecond) - T) / Depth | Acc],
                          Buf2}
                 end, {[], Buf0}, lists:seq(1, Ops div Depth)),
    gen_tcp:close(Sock),
    Lat.

raw_read_n(_Sock, Buf, 0) -> Buf;
raw_read_n(Sock, Buf, N) ->
    {ok, _, Buf2} = raw_read_reply(Sock, Buf),
    raw_read_n(Sock, Buf2, N - 1).

raw_concurrent(Host, Port, Val, Ops) ->
    Per = Ops div 8,
    Parent = self(),
    [spawn(fun() ->
                   {Sock, Buf0} = raw_connect(Host, Port),
                   GetF = beat_v2:encode_frame(16#02, <<"bench:k">>, <<>>),
                   SetF = beat_v2:encode_frame(16#03, <<"bench:k">>, Val),
                   lists:foldl(
                     fun(I, Buf) ->
                             ok = gen_tcp:send(Sock, case I rem 2 of
                                                         0 -> GetF;
                                                         1 -> SetF
                                                     end),
                             {ok, _, Buf2} = raw_read_reply(Sock, Buf),
                             Buf2
                     end, Buf0, lists:seq(1, Per)),
                   gen_tcp:close(Sock),
                   Parent ! done
           end) || _ <- lists:seq(1, 8)],
    [receive done -> ok end || _ <- lists:seq(1, 8)],
    [0].

raw_batch(Host, Port, Val, Ops, Depth) ->
    {Sock, Buf0} = raw_connect(Host, Port),
    GetF = beat_v2:encode_frame(16#02, <<"bench:k">>, <<>>),
    SetF = beat_v2:encode_frame(16#03, <<"bench:k">>, Val),
    Subs = iolist_to_binary([case I rem 2 of 0 -> GetF; 1 -> SetF end
                             || I <- lists:seq(1, Depth)]),
    Wire = beat_v2:encode_frame(16#17, <<>>, Subs),
    {Lat, _} = lists:foldl(
                 fun(_, {Acc, Buf}) ->
                         T = erlang:monotonic_time(microsecond),
                         ok = gen_tcp:send(Sock, Wire),
                         {ok, _, Buf2} = raw_read_reply(Sock, Buf),
                         {[(erlang:monotonic_time(microsecond) - T) / Depth | Acc],
                          Buf2}
                 end, {[], Buf0}, lists:seq(1, Ops div Depth)),
    gen_tcp:close(Sock),
    Lat.

raw_pool(Host, Port, Val, Ops) ->
    Parent = self(),
    %% 8 raw connections held by a queue process; 32 workers borrow.
    Queue = spawn(fun() -> raw_queue([raw_connect(Host, Port)
                                       || _ <- lists:seq(1, 8)]) end),
    Per = Ops div 32,
    GetF = beat_v2:encode_frame(16#02, <<"bench:k">>, <<>>),
    SetF = beat_v2:encode_frame(16#03, <<"bench:k">>, Val),
    [spawn(fun() ->
                   [begin
                        Queue ! {take, self()},
                        {Sock, Buf} = receive {conn, C} -> C end,
                        ok = gen_tcp:send(Sock, case I rem 2 of
                                                    0 -> GetF;
                                                    1 -> SetF
                                                end),
                        {ok, _, Buf2} = raw_read_reply(Sock, Buf),
                        Queue ! {give, {Sock, Buf2}}
                    end || I <- lists:seq(1, Per)],
                   Parent ! done
           end) || _ <- lists:seq(1, 32)],
    [receive done -> ok end || _ <- lists:seq(1, 32)],
    Queue ! stop,
    [0].

raw_queue(Conns) ->
    receive
        {take, From} ->
            case Conns of
                [C | Rest] ->
                    From ! {conn, C},
                    raw_queue(Rest);
                [] ->
                    receive {give, C} -> From ! {conn, C} end,
                    raw_queue([])
            end;
        {give, C} -> raw_queue([C | Conns]);
        stop -> [gen_tcp:close(S) || {S, _} <- Conns], ok
    end.

raw_pubsub(Host, Port, Val, Ops) ->
    {SubSock, SubBuf} = raw_connect(Host, Port),
    SubF = beat_v2:encode_frame(16#13, <<"bench:chan">>, <<>>),
    ok = gen_tcp:send(SubSock, SubF),
    {ok, _, SubBuf2} = raw_read_reply(SubSock, SubBuf),
    {PubSock, PubBuf} = raw_connect(Host, Port),
    PubF = beat_v2:encode_frame(16#12, <<"bench:chan">>, Val),
    Parent = self(),
    spawn(fun() ->
                  lists:foldl(fun(_, Buf) ->
                                      {ok, _, B2} =
                                          raw_read_reply(SubSock, Buf),
                                      B2
                              end, SubBuf2, lists:seq(1, Ops)),
                  Parent ! done
          end),
    {Lat, _} = lists:foldl(
                 fun(I, {Acc, Buf}) ->
                         T = erlang:monotonic_time(microsecond),
                         ok = gen_tcp:send(PubSock, PubF),
                         {ok, _, Buf2} = raw_read_reply(PubSock, Buf),
                         Acc2 = case I rem 10 of
                                    0 -> [erlang:monotonic_time(microsecond) - T | Acc];
                                    _ -> Acc
                                end,
                         {Acc2, Buf2}
                 end, {[], PubBuf}, lists:seq(1, Ops)),
    receive done -> ok after 30000 -> ok end,
    gen_tcp:close(PubSock),
    gen_tcp:close(SubSock),
    Lat.

%% ---- mocks ----
start_mocks() ->
    Parent = self(),
    spawn(fun() -> mock_v2_init(Parent) end),
    receive {v2_port, P} -> P end.

mock_v2_init(Parent) ->
    ets:new(bench_store, [named_table, public, set]),
    ets:new(bench_subs, [named_table, public, bag]),
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw},
                                     {active, false}, {reuseaddr, true},
                                     {nodelay, true}]),
    {ok, Port} = inet:port(LSock),
    Parent ! {v2_port, Port},
    mock_v2_accept(LSock).

mock_v2_accept(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            inet:setopts(Sock, [{nodelay, true}]),
            spawn(fun() -> mock_v2_serve(Sock, <<>>) end),
            mock_v2_accept(LSock);
        {error, _} -> ok
    end.

mock_v2_serve(Sock, Buf) ->
    case beat_v2:parse_frame(Buf) of
        {ok, Frame, Rest} ->
            Out = mock_v2_handle(Sock, Frame),
            case {Out, maps:get(flags, Frame) band 1} of
                {<<>>, _} -> ok;
                {_, 1} -> ok;
                _ -> gen_tcp:send(Sock, Out)
            end,
            case maps:get(type, Frame) of
                16#1A -> gen_tcp:close(Sock);
                _ -> mock_v2_serve(Sock, Rest)
            end;
        incomplete ->
            case gen_tcp:recv(Sock, 0, 30000) of
                {ok, Chunk} ->
                    mock_v2_serve(Sock, <<Buf/binary, Chunk/binary>>);
                {error, _} -> gen_tcp:close(Sock)
            end;
        {error, _} -> gen_tcp:close(Sock)
    end.

mock_reply(Type, Body) ->
    <<Type:8, 0:8, 0:16/little, (byte_size(Body)):32/little, Body/binary>>.

mock_v2_handle(_Sock, #{type := 16#00}) ->
    Fixed = <<2:16/little, 16#3FF:32/little, 1024:32/little,
              1048576:32/little, 16777216:32/little, 10000:32/little,
              1024:32/little, 16777216:32/little, 262144:32/little,
              1:8, 3:8, 0:8, 0:8, 7:64/little, 86400000:32/little>>,
    mock_reply(16#00, Fixed);
mock_v2_handle(Sock, #{type := 16#17, body := Body}) ->
    Slots = mock_batch_slots(Sock, Body, []),
    mock_reply(16#09, iolist_to_binary(Slots));
mock_v2_handle(Sock, Frame) ->
    #{type := Op, hint := KLen, body := Body} = Frame,
    Key = binary:part(Body, 0, KLen),
    Args = binary:part(Body, KLen, byte_size(Body) - KLen),
    case Op of
        16#02 ->
            case ets:lookup(bench_store, Key) of
                [{Key, V}] -> mock_reply(16#01, V);
                [] -> mock_reply(16#04, <<>>)
            end;
        16#03 ->
            ets:insert(bench_store, {Key, Args}),
            mock_reply(16#00, <<>>);
        16#05 ->
            N = ets:update_counter(bench_store, Key, 1, {Key, 0}),
            mock_reply(16#02, <<N:64/little-signed>>);
        16#13 ->
            ets:insert(bench_subs, {Key, Sock}),
            mock_reply(16#00, <<>>);
        16#12 ->
            Seq = ets:update_counter(bench_store, {seq, Key}, 1,
                                     {{seq, Key}, 0}),
            Push = mock_reply(16#08,
                              <<(byte_size(Key)):16/little, Key/binary,
                                0:16/little, Seq:64/little, 7:64/little,
                                Args/binary>>),
            Targets = [S || {_, S} <- ets:lookup(bench_subs, Key)],
            Delivered = lists:foldl(
                          fun(S, Acc) ->
                                  case gen_tcp:send(S, Push) of
                                      ok -> Acc + 1;
                                      _ -> Acc
                                  end
                          end, 0, Targets),
            mock_reply(16#02, <<Delivered:64/little-signed>>);
        16#1A -> mock_reply(16#00, <<>>);
        _ -> mock_reply(16#00, <<>>)
    end.

mock_batch_slots(_Sock, <<>>, Acc) -> lists:reverse(Acc);
mock_batch_slots(Sock, Bin, Acc) ->
    {ok, Frame, Rest} = beat_v2:parse_frame(Bin),
    case maps:get(flags, Frame) band 1 of
        1 -> mock_v2_handle(Sock, Frame), mock_batch_slots(Sock, Rest, Acc);
        0 -> mock_batch_slots(Sock, Rest, [mock_v2_handle(Sock, Frame) | Acc])
    end.

