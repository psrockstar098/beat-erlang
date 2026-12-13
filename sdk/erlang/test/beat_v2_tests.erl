%%% BEAT v2.2.1 Erlang SDK tests: golden vectors (shared across lane-4
%%% SDKs), spec-faithful mock v2 server, v1 fallback mock, optional
%%% real server via BEAT_V2_ADDR=host:port (skipped + stated when unset;
%%% no v2 server on origin/main yet).
-module(beat_v2_tests).
-include_lib("eunit/include/eunit.hrl").

hex(S) -> binary:decode_hex(list_to_binary(S)).

golden_encode_test() ->
    ?assertEqual(hex("02000300030000006b6579"),
                 beat_v2:encode_frame(16#02, <<"key">>, <<>>)),
    ?assertEqual(hex("03110100080000000600010100026b76"),
                 beat_v2:encode_frame(16#03, <<"k">>, <<"v">>, true,
                                      beat_v2:ext_block(#{durability => 2}))),
    Idem = list_to_binary(lists:seq(0, 15)),
    Trace = list_to_binary(lists:seq(16, 31)),
    ?assertEqual(hex("05100100300000002f0002040088130000031000000102030405060708090a0b0c0d0e0f041000101112131415161718191a1b1c1d1e1f6e"),
                 beat_v2:encode_frame(16#05, <<"n">>, <<>>, false,
                                      beat_v2:ext_block(#{deadline_ms => 5000,
                                                          idempotency_key => Idem,
                                                          trace_id => Trace}))),
    ?assertEqual(hex("000000003b00000002000200ff0300000000000000000001000010000000040000000000000000000000000000000000020800626561742d73646b030500322e322e31"),
                 beat_v2:encode_frame(16#00, <<>>,
                                      beat_v2:hello_body(#{sdk_name => <<"beat-sdk">>}))),
    Sub = <<(beat_v2:encode_frame(16#03, <<"a">>, <<"1">>))/binary,
            (beat_v2:encode_frame(16#02, <<"a">>, <<>>))/binary>>,
    ?assertEqual(hex("170400001300000003000100020000006131020001000100000061"),
                 beat_v2:encode_frame(16#17, <<>>, Sub)),
    ?assertEqual(hex("1b000000040000004d000000"),
                 beat_v2:encode_frame(16#1B, <<>>, <<77:32/little>>)),
    ?assertEqual(hex("20000100050000006801006676"),
                 beat_v2:encode_frame(16#20, <<"h">>, <<1:16/little, "f", "v">>)).

golden_decode_test() ->
    {ok, HF, <<>>} = beat_v2:parse_frame(
                       hex("00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300000807060504030201005c26054304000000000144040000001000")),
    {ok, Hello} = beat_v2:parse_hello_reply(maps:get(body, HF)),
    ?assertEqual(2, maps:get(proto, Hello)),
    ?assertEqual(16#3FF, maps:get(features, Hello)),
    ?assertEqual(1024, maps:get(max_key, Hello)),
    ?assertEqual(1048576, maps:get(max_value, Hello)),
    ?assertEqual(16777216, maps:get(max_frame_body, Hello)),
    ?assertEqual(10000, maps:get(max_batch_ops, Hello)),
    ?assertEqual(262144, maps:get(max_push_payload, Hello)),
    ?assertEqual(1, maps:get(default_durability, Hello)),
    ?assertEqual(3, maps:get(max_durability, Hello)),
    ?assertEqual(false, maps:get(auth_required, Hello)),
    ?assertEqual(16#0102030405060708, maps:get(server_epoch, Hello)),
    ?assertEqual(86400000, maps:get(idempotency_window_ms, Hello)),
    ?assertEqual(16777216, maps:get(max_frame_body_to_server, Hello)),
    {ok, IF, <<>>} = beat_v2:parse_frame(hex("020200000800000044332211feffffffffffffff")),
    ?assertEqual(16#11223344, maps:get(id, IF)),
    ?assertEqual({ok, -2}, beat_v2:decode_reply(IF)),
    {ok, EF, <<>>} = beat_v2:parse_frame(hex("0100000000000000")),
    ?assertEqual({ok, <<>>}, beat_v2:decode_reply(EF)),
    {ok, NF, <<>>} = beat_v2:parse_frame(hex("0400000000000000")),
    ?assertEqual({ok, undefined}, beat_v2:decode_reply(NF)),
    {ok, AF, <<>>} = beat_v2:parse_frame(hex("050000002200000004000000010100000061000000000002080000000700000000000000030100000001")),
    ?assertEqual({ok, [<<"a">>, undefined, 7, true]}, beat_v2:decode_reply(AF)),
    {ok, MF, <<>>} = beat_v2:parse_frame(hex("0500000018000000630000000000000002000000010100000061010100000062")),
    ?assertEqual({ok, {99, [<<"a">>, <<"b">>]}}, beat_v2:decode_reply(MF, true)),
    {ok, MapF, <<>>} = beat_v2:parse_frame(hex("06000000140000000100000001006b02080000000300000000000000")),
    ?assertEqual({ok, #{<<"k">> => 3}}, beat_v2:decode_reply(MapF)),
    {ok, ErrF, <<>>} = beat_v2:parse_frame(hex("0700000018000000140002010b0001040002000000060100057061727469616c")),
    {error, {server, 20, unavailable, executed_partial, true, <<"partial">>, Details}} =
        beat_v2:decode_reply(ErrF),
    ?assertEqual(2, maps:get(applied_count, Details)),
    ?assertEqual(<<5>>, maps:get(outcome_bitmap, Details)),
    {ok, PF, <<>>} = beat_v2:parse_frame(hex("080000001a00000004006e65777300002a0000000000000007000000000000006869")),
    {push, Push} = beat_v2:decode_reply(PF),
    ?assertEqual(<<"news">>, maps:get(channel, Push)),
    ?assertEqual(undefined, maps:get(pattern, Push)),
    ?assertEqual(42, maps:get(seq, Push)),
    ?assertEqual(7, maps:get(epoch, Push)),
    ?assertEqual(<<"hi">>, maps:get(payload, Push)),
    {ok, DF, <<>>} = beat_v2:parse_frame(hex("021000000e0000000600410100030500000000000000")),
    ?assertEqual(3, maps:get(durability_achieved, maps:get(ext, DF))),
    ?assertEqual({ok, 5}, beat_v2:decode_reply(DF)),
    ?assertEqual(incomplete, beat_v2:parse_frame(<<2, 0, 3>>)),
    ?assertMatch({error, {protocol, _}},
                 beat_v2:parse_frame(<<2, 16#08, 3:16/little, 3:32/little, "key">>)).

%%%===================================================================
%%% Mock v2 server (spec subset, ETS-backed)
%%%===================================================================

mock_start(Opts) ->
    Parent = self(),
    Pid = spawn(fun() -> mock_init(Parent, Opts) end),
    receive {mock_port, Pid, Port} -> {Pid, Port} end.

mock_init(Parent, Opts) ->
    [case ets:info(T) of
         undefined -> ets:new(T, [named_table, public, Type]);
         _ -> ets:delete_all_objects(T)
     end || {T, Type} <- [{mock_store, set}, {mock_subs, bag},
                          {mock_seq, set}]],
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                     {reuseaddr, true}, {nodelay, true}]),
    {ok, Port} = inet:port(LSock),
    Parent ! {mock_port, self(), Port},
    mock_accept(LSock, Opts).

mock_accept(LSock, Opts) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            inet:setopts(Sock, [{nodelay, true}]),
            spawn(fun() -> mock_serve(Sock, Opts, <<>>, false, []) end),
            mock_accept(LSock, Opts);
        {error, _} -> ok
    end.

reply(Type, Body) -> reply(Type, Body, 0, undefined).
reply(Type, Body, Flags, Id) ->
    F = Flags bor (case Id of undefined -> 0; _ -> 16#02 end),
    IdBin = case Id of undefined -> <<>>; _ -> <<Id:32/little>> end,
    <<Type:8, F:8, 0:16/little, (byte_size(Body)):32/little,
      IdBin/binary, Body/binary>>.

err_reply(Code, State, Retry, Msg, Id) -> err_reply(Code, State, Retry, Msg, Id, <<>>).
err_reply(Code, State, Retry, Msg, Id, Details) ->
    Body = <<Code:16/little, State:8, Retry:8,
             (byte_size(Details)):16/little, Details/binary, Msg/binary>>,
    reply(16#07, Body, 0, Id).

mock_serve(Sock, Opts, Buf, Negotiated, MySubs) ->
    case beat_v2:parse_frame(Buf) of
        {ok, Frame, Rest} ->
            case mock_handle(Sock, Opts, Frame, Negotiated, MySubs) of
                {continue, Neg2, Subs2} -> mock_serve(Sock, Opts, Rest, Neg2, Subs2);
                close ->
                    ets:match_delete(mock_subs, {'_', Sock}),
                    gen_tcp:close(Sock)
            end;
        incomplete ->
            case gen_tcp:recv(Sock, 0, 30000) of
                {ok, Chunk} ->
                    mock_serve(Sock, Opts, <<Buf/binary, Chunk/binary>>,
                               Negotiated, MySubs);
                {error, _} ->
                    ets:match_delete(mock_subs, {'_', Sock}),
                    gen_tcp:close(Sock)
            end;
        {error, _} -> gen_tcp:close(Sock)
    end.

mock_handle(Sock, Opts, #{type := 16#00, body := Body, id := Id}, false, Subs) ->
    <<_Min:16/little, _Max:16/little, Supported:32/little,
      Required:32/little, MaxFbRecv:32/little, MaxValRecv:32/little,
      MaxPushRecv:32/little, _ClientId:16/binary, _/binary>> = Body,
    Features = maps:get(features, Opts, 16#3FF),
    case Required band (bnot Features) of
        0 ->
            SendCap = maps:get(send_cap, Opts, 16777216),
            Fixed = <<2:16/little, (Supported band Features):32/little,
                      1024:32/little, (min(MaxValRecv, 1048576)):32/little,
                      (min(MaxFbRecv, SendCap)):32/little, 10000:32/little,
                      1024:32/little, 16777216:32/little,
                      (min(MaxPushRecv, 262144)):32/little,
                      1:8, 3:8, (case maps:get(auth_required, Opts, false) of
                                    true -> 1; false -> 0 end):8, 0:8,
                      7:64/little, 86400000:32/little>>,
            Tlvs = <<16#41:8, 4:16/little, "mock",
                     16#43:8, 4:16/little, 16777216:32/little,
                     16#44:8, 4:16/little, 1048576:32/little>>,
            gen_tcp:send(Sock, reply(16#00, <<Fixed/binary, Tlvs/binary>>, 0, Id)),
            {continue, true, Subs};
        Missing ->
            Detail = <<16#02:8, 4:16/little, Missing:32/little>>,
            gen_tcp:send(Sock, err_reply(5, 0, 0, <<"missing features">>, Id, Detail)),
            {continue, false, Subs}
    end;
mock_handle(Sock, _Opts, #{type := 16#00, id := Id}, true, Subs) ->
    gen_tcp:send(Sock, err_reply(7, 0, 0, <<"already negotiated">>, Id)),
    {continue, true, Subs};
mock_handle(Sock, _Opts, #{id := Id}, false, _Subs) ->
    gen_tcp:send(Sock, err_reply(6, 0, 0, <<"not negotiated">>, Id)),
    close;
mock_handle(Sock, Opts, #{type := 16#17, body := Body, id := Id}, true, Subs) ->
    Slots = mock_batch_slots(Sock, Opts, Body, Subs, []),
    SendCap = maps:get(send_cap, Opts, 16777216),
    Chunks = chunk_slots(Slots, SendCap, [], <<>>),
    N = length(Chunks),
    [gen_tcp:send(Sock, reply(16#09, Chunk,
                               case I < N of true -> 16#04; false -> 0 end, Id))
     || {I, Chunk} <- lists:zip(lists:seq(1, N), Chunks)],
    {continue, true, Subs};
mock_handle(Sock, Opts, Frame, true, Subs) ->
    #{type := Op, flags := Flags, hint := KLen, body := Body, id := Id} = Frame,
    Key = binary:part(Body, 0, KLen),
    Args = binary:part(Body, KLen, byte_size(Body) - KLen),
    {Out, Subs2, Close} = mock_exec(Sock, Opts, Op, Key, Args, Id, Subs),
    case Flags band 16#01 of
        0 -> gen_tcp:send(Sock, Out);
        _ -> ok
    end,
    case Close of true -> close; false -> {continue, true, Subs2} end.

chunk_slots([], _Cap, Acc, Cur) -> lists:reverse([Cur | Acc]);
chunk_slots([S | Rest], Cap, Acc, Cur) ->
    case Cur =/= <<>> andalso byte_size(Cur) + byte_size(S) > Cap of
        true -> chunk_slots(Rest, Cap, [Cur | Acc], S);
        false -> chunk_slots(Rest, Cap, Acc, <<Cur/binary, S/binary>>)
    end.

mock_batch_slots(_Sock, _Opts, <<>>, _Subs, Acc) -> lists:reverse(Acc);
mock_batch_slots(Sock, Opts, Bin, Subs, Acc) ->
    {ok, Frame, Rest} = beat_v2:parse_frame(Bin),
    #{type := Op, flags := Flags, hint := KLen, body := Body, id := Id} = Frame,
    Quiet = Flags band 16#01 =/= 0,
    Out = case lists:member(Op, [16#00, 16#1A, 16#13, 16#14, 16#17]) of
              true -> err_reply(1, 0, 0, <<"illegal in batch">>, Id);
              false ->
                  Key = binary:part(Body, 0, KLen),
                  Args = binary:part(Body, KLen, byte_size(Body) - KLen),
                  {O, _, _} = mock_exec(Sock, Opts, Op, Key, Args, Id, Subs),
                  O
          end,
    mock_batch_slots(Sock, Opts, Rest, Subs,
                     case Quiet of true -> Acc; false -> [Out | Acc] end).

store_get(K) ->
    case ets:lookup(mock_store, K) of
        [{K, V}] -> V;
        [] -> undefined
    end.

array_body(Vals) ->
    iolist_to_binary([<<(length(Vals)):32/little>> |
                      [case V of
                           undefined -> <<0:8, 0:32/little>>;
                           _ -> <<1:8, (byte_size(V)):32/little, V/binary>>
                       end || V <- Vals]]).

member(<<Len:16/little, Rest/binary>>) ->
    <<M:Len/binary, Tail/binary>> = Rest,
    {M, Tail}.

mock_exec(Sock, _Opts, Op, Key, Args, Id, Subs) ->
    case Op of
        16#01 ->
            {case Args of <<>> -> reply(16#00, <<>>, 0, Id);
                          _ -> reply(16#01, Args, 0, Id) end, Subs, false};
        16#02 ->
            {case store_get(Key) of
                 undefined -> reply(16#04, <<>>, 0, Id);
                 V -> reply(16#01, V, 0, Id)
             end, Subs, false};
        16#03 ->
            case Key of
                <<"overloaded">> ->
                    {err_reply(11, 0, 1, <<"overloaded">>, Id), Subs, false};
                _ ->
                    ets:insert(mock_store, {Key, Args}),
                    {reply(16#00, <<>>, 0, Id), Subs, false}
            end;
        16#04 ->
            Existed = ets:member(mock_store, Key),
            ets:delete(mock_store, Key),
            {reply(16#02, <<(case Existed of true -> 1; false -> 0 end):64/little-signed>>, 0, Id), Subs, false};
        16#05 -> mock_incr(Key, 1, Id, Subs);
        16#06 -> <<D:64/little-signed>> = Args, mock_incr(Key, D, Id, Subs);
        16#07 -> <<D:64/little-signed>> = Args, mock_incr(Key, -D, Id, Subs);
        16#08 ->
            <<V:64/little-signed>> = Args,
            ets:insert(mock_store, {Key, integer_to_binary(V)}),
            {reply(16#00, <<>>, 0, Id), Subs, false};
        16#09 ->
            {M, _} = member(Args),
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            Added = case maps:is_key(M, Set) of true -> 0; false -> 1 end,
            ets:insert(mock_store, {Key, Set#{M => true}}),
            {reply(16#02, <<Added:64/little-signed>>, 0, Id), Subs, false};
        16#0A ->
            {M, _} = member(Args),
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            Removed = case maps:is_key(M, Set) of true -> 1; false -> 0 end,
            ets:insert(mock_store, {Key, maps:remove(M, Set)}),
            {reply(16#02, <<Removed:64/little-signed>>, 0, Id), Subs, false};
        16#0B ->
            {M, _} = member(Args),
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            {reply(16#03, <<(case maps:is_key(M, Set) of true -> 1; false -> 0 end)>>, 0, Id), Subs, false};
        16#0C ->
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            {reply(16#02, <<(maps:size(Set)):64/little-signed>>, 0, Id), Subs, false};
        16#0D ->
            <<Cursor:64/little, Count:32/little>> = Args,
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            All = lists:sort(maps:keys(Set)),
            Page = lists:sublist(All, Cursor + 1, Count),
            Next = case Cursor + length(Page) < length(All) of
                       true -> Cursor + length(Page);
                       false -> 0
                   end,
            {reply(16#05, <<Next:64/little, (array_body(Page))/binary>>, 0, Id), Subs, false};
        16#0E ->
            Exists = ets:member(mock_store, Key),
            {reply(16#03, <<(case Exists of true -> 1; false -> 0 end)>>, 0, Id), Subs, false};
        16#0F ->
            V = case ets:member(mock_store, Key) of true -> -1; false -> -2 end,
            {reply(16#02, <<V:64/little-signed>>, 0, Id), Subs, false};
        16#10 ->
            <<_Ttl:64/little-signed, Val/binary>> = Args,
            ets:insert(mock_store, {Key, Val}),
            {reply(16#00, <<>>, 0, Id), Subs, false};
        16#11 ->
            <<_Ttl:64/little-signed, Rest/binary>> = Args,
            {M, _} = member(Rest),
            Set = case store_get(Key) of undefined -> #{}; S -> S end,
            Added = case maps:is_key(M, Set) of true -> 0; false -> 1 end,
            ets:insert(mock_store, {Key, Set#{M => true}}),
            {reply(16#02, <<Added:64/little-signed>>, 0, Id), Subs, false};
        16#12 ->
            Seq = ets:update_counter(mock_seq, Key, 1, {Key, 0}),
            Targets = [S || {_, S} <- ets:lookup(mock_subs, Key)],
            PushBody = <<(byte_size(Key)):16/little, Key/binary,
                         0:16/little, Seq:64/little, 7:64/little, Args/binary>>,
            [gen_tcp:send(S, reply(16#08, PushBody)) || S <- Targets],
            {reply(16#02, <<(length(Targets)):64/little-signed>>, 0, Id), Subs, false};
        16#13 ->
            ets:insert(mock_subs, {Key, Sock}),
            {reply(16#00, <<>>, 0, Id), [Key | Subs], false};
        16#14 ->
            ets:insert(mock_subs, {Key, Sock}),
            {reply(16#00, <<>>, 0, Id), [Key | Subs], false};
        16#15 ->
            case Key of
                <<>> -> ets:match_delete(mock_subs, {'_', Sock});
                _ -> ets:delete_object(mock_subs, {Key, Sock})
            end,
            {reply(16#00, <<>>, 0, Id), Subs, false};
        16#16 ->
            Chans = lists:usort([Ch || {Ch, _} <- ets:tab2list(mock_subs)]),
            {reply(16#05, array_body(Chans), 0, Id), Subs, false};
        16#18 ->
            Body = <<1:32/little, 4:16/little, "keys",
                     2:8, 8:32/little, (ets:info(mock_store, size)):64/little-signed>>,
            {reply(16#06, Body, 0, Id), Subs, false};
        16#19 ->
            {case Args of
                 <<"secret">> -> reply(16#00, <<>>, 0, Id);
                 _ -> err_reply(8, 0, 0, <<"unauthenticated">>, Id)
             end, Subs, false};
        16#1A -> {reply(16#00, <<>>, 0, Id), Subs, true};
        16#1B -> {reply(16#02, <<0:64/little-signed>>, 0, Id), Subs, false};
        16#20 ->
            {F, Val} = member(Args),
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            ets:insert(mock_store, {Key, H#{F => Val}}),
            {reply(16#00, <<>>, 0, Id), Subs, false};
        16#21 ->
            {F, _} = member(Args),
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            {case maps:get(F, H, undefined) of
                 undefined -> reply(16#04, <<>>, 0, Id);
                 V -> reply(16#01, V, 0, Id)
             end, Subs, false};
        16#22 ->
            {F, _} = member(Args),
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            Removed = case maps:is_key(F, H) of true -> 1; false -> 0 end,
            ets:insert(mock_store, {Key, maps:remove(F, H)}),
            {reply(16#02, <<Removed:64/little-signed>>, 0, Id), Subs, false};
        16#23 ->
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            Entries = iolist_to_binary(
                        [[<<(byte_size(K)):16/little, K/binary,
                           1:8, (byte_size(V)):32/little, V/binary>>
                          || {K, V} <- maps:to_list(H)]]),
            {reply(16#06, <<(maps:size(H)):32/little, Entries/binary>>, 0, Id), Subs, false};
        16#24 ->
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            {reply(16#02, <<(maps:size(H)):64/little-signed>>, 0, Id), Subs, false};
        16#25 ->
            {F, Rest} = member(Args),
            <<D:64/little-signed>> = Rest,
            H = case store_get(Key) of undefined -> #{}; M -> M end,
            Cur = binary_to_integer(maps:get(F, H, <<"0">>)) + D,
            ets:insert(mock_store, {Key, H#{F => integer_to_binary(Cur)}}),
            {reply(16#02, <<Cur:64/little-signed>>, 0, Id), Subs, false};
        16#26 ->
            <<Cursor:64/little, Count:32/little>> = Args,
            All = lists:sort([K || {K, V} <- ets:tab2list(mock_store),
                                   is_binary(V),
                                   binary:longest_common_prefix([K, Key]) =:= byte_size(Key)]),
            Page = lists:sublist(All, Cursor + 1, Count),
            Next = case Cursor + length(Page) < length(All) of
                       true -> Cursor + length(Page);
                       false -> 0
                   end,
            {reply(16#05, <<Next:64/little, (array_body(Page))/binary>>, 0, Id), Subs, false};
        16#27 ->
            <<Count:32/little, Rest/binary>> = Args,
            Keys = parse_mget_keys(Count, Rest, []),
            Vals = [case store_get(K) of
                        V when is_binary(V) -> V;
                        _ -> undefined
                    end || K <- Keys],
            {reply(16#05, array_body(Vals), 0, Id), Subs, false};
        16#28 ->
            <<Count:32/little, Rest/binary>> = Args,
            Pairs = parse_mset_pairs(Count, Rest, []),
            case lists:keymember(<<"boom">>, 1, Pairs) of
                true ->
                    {Applied, Bitmap} = apply_until_boom(Pairs, 0, 0),
                    Details = <<16#01:8, 4:16/little, Applied:32/little,
                                16#06:8, 1:16/little, Bitmap:8>>,
                    {err_reply(20, 2, 1, <<"partial">>, Id, Details), Subs, false};
                false ->
                    [ets:insert(mock_store, {K, V}) || {K, V} <- Pairs],
                    {reply(16#02, <<Count:64/little-signed>>, 0, Id), Subs, false}
            end;
        _ ->
            {err_reply(2, 0, 0, <<"unknown op">>, Id), Subs, false}
    end.

mock_incr(Key, Delta, Id, Subs) ->
    Cur = case store_get(Key) of
              undefined -> 0;
              V -> binary_to_integer(V)
          end,
    Total = Cur + Delta,
    ets:insert(mock_store, {Key, integer_to_binary(Total)}),
    {reply(16#02, <<Total:64/little-signed>>, 0, Id), Subs, false}.

parse_mget_keys(0, _, Acc) -> lists:reverse(Acc);
parse_mget_keys(N, <<KLen:16/little, Rest/binary>>, Acc) ->
    <<K:KLen/binary, Tail/binary>> = Rest,
    parse_mget_keys(N - 1, Tail, [K | Acc]).

parse_mset_pairs(0, _, Acc) -> lists:reverse(Acc);
parse_mset_pairs(N, <<KLen:16/little, Rest/binary>>, Acc) ->
    <<K:KLen/binary, VLen:32/little, Rest2/binary>> = Rest,
    <<V:VLen/binary, Tail/binary>> = Rest2,
    parse_mset_pairs(N - 1, Tail, [{K, V} | Acc]).

apply_until_boom([], Applied, Bitmap) -> {Applied, Bitmap};
apply_until_boom([{<<"boom">>, _} | _], Applied, Bitmap) -> {Applied, Bitmap};
apply_until_boom([{K, V} | Rest], Applied, Bitmap) ->
    ets:insert(mock_store, {K, V}),
    apply_until_boom(Rest, Applied + 1, Bitmap bor (1 bsl Applied)).

%%%===================================================================
%%% Integration tests
%%%===================================================================

op_suite(C, Pfx) ->
    K = fun(S) -> <<Pfx/binary, ":", S/binary>> end,
    ?assertEqual({ok, ok}, beat_v2:ping(C)),
    ?assertEqual({ok, <<"echo">>}, beat_v2:ping(C, <<"echo">>)),
    ?assertEqual({ok, ok}, beat_v2:set(C, K(<<"k">>), <<"v", 0, 255, " bin">>)),
    ?assertEqual({ok, <<"v", 0, 255, " bin">>}, beat_v2:get(C, K(<<"k">>))),
    ?assertEqual({ok, undefined}, beat_v2:get(C, K(<<"missing">>))),
    ?assertEqual({ok, ok}, beat_v2:set(C, K(<<"empty">>), <<>>)),
    ?assertEqual({ok, <<>>}, beat_v2:get(C, K(<<"empty">>))),
    ?assertEqual({ok, 1}, beat_v2:incr(C, K(<<"n">>))),
    ?assertEqual({ok, 6}, beat_v2:incrby(C, K(<<"n">>), 5)),
    ?assertEqual({ok, 4}, beat_v2:decrby(C, K(<<"n">>), 2)),
    ?assertEqual({ok, ok}, beat_v2:setctr(C, K(<<"n">>), 100)),
    ?assertEqual({ok, 101}, beat_v2:incr(C, K(<<"n">>))),
    ?assertEqual({ok, 1}, beat_v2:addset(C, K(<<"s">>), <<"a">>)),
    ?assertEqual({ok, 0}, beat_v2:addset(C, K(<<"s">>), <<"a">>)),
    ?assertEqual({ok, true}, beat_v2:hasset(C, K(<<"s">>), <<"a">>)),
    ?assertEqual({ok, 1}, beat_v2:card(C, K(<<"s">>))),
    ?assertEqual({ok, 1}, beat_v2:addset(C, K(<<"s">>), <<"b">>)),
    {ok, {Cursor, Page1}} = beat_v2:members(C, K(<<"s">>), 0, 1),
    ?assertEqual(1, length(Page1)),
    ?assert(Cursor =/= 0),
    {ok, {0, Page2}} = beat_v2:members(C, K(<<"s">>), Cursor, 10),
    ?assertEqual(1, length(Page2)),
    ?assertEqual({ok, 1}, beat_v2:delset(C, K(<<"s">>), <<"a">>)),
    ?assertEqual({ok, true}, beat_v2:expire(C, K(<<"k">>), 60000)),
    ?assertEqual({ok, -2}, beat_v2:ttl(C, K(<<"nope">>))),
    ?assertEqual({ok, ok}, beat_v2:setex(C, K(<<"ex">>), 60000, <<"x">>)),
    ?assertEqual({ok, <<"x">>}, beat_v2:get(C, K(<<"ex">>))),
    ?assertEqual({ok, 1}, beat_v2:addsetex(C, K(<<"sx">>), 60000, <<"m">>)),
    ?assertEqual({ok, 1}, beat_v2:del(C, K(<<"ex">>))),
    ?assertEqual({ok, 0}, beat_v2:del(C, K(<<"ex">>))),
    ?assertEqual({ok, ok}, beat_v2:hset(C, K(<<"h">>), <<"f1">>, <<"v1">>)),
    ?assertEqual({ok, <<"v1">>}, beat_v2:hget(C, K(<<"h">>), <<"f1">>)),
    ?assertEqual({ok, undefined}, beat_v2:hget(C, K(<<"h">>), <<"nope">>)),
    ?assertEqual({ok, #{<<"f1">> => <<"v1">>}}, beat_v2:hgetall(C, K(<<"h">>))),
    ?assertEqual({ok, 1}, beat_v2:hlen(C, K(<<"h">>))),
    ?assertEqual({ok, 3}, beat_v2:hincrby(C, K(<<"h">>), <<"n">>, 3)),
    ?assertEqual({ok, 1}, beat_v2:hdel(C, K(<<"h">>), <<"f1">>)),
    ?assertEqual({ok, 2}, beat_v2:mset(C, [{K(<<"m1">>), <<"1">>},
                                           {K(<<"m2">>), <<"2">>}])),
    ?assertEqual({ok, [<<"1">>, undefined, <<"2">>]},
                 beat_v2:mget(C, [K(<<"m1">>), K(<<"zz">>), K(<<"m2">>)])),
    {ok, {_, ScanKeys}} = beat_v2:scan(C, K(<<"m">>), 0, 10),
    ?assert(lists:member(K(<<"m1">>), ScanKeys)),
    {ok, Stats} = beat_v2:stats(C),
    ?assert(maps:is_key(<<"keys">>, Stats) orelse maps:is_key(<<"ops_total">>, Stats)),
    ?assertEqual({ok, [ok, <<"1">>, 1]},
                 beat_v2:pipeline(C, [{set, K(<<"p">>), <<"1">>},
                                      {get, K(<<"p">>)},
                                      {incr, K(<<"pn">>)}])),
    ?assertEqual({ok, [ok, <<"1">>, 1]},
                 beat_v2:batch(C, [{set, K(<<"b">>), <<"1">>},
                                   {get, K(<<"b">>)},
                                   {incr, K(<<"bn">>)}])),
    ?assertEqual({ok, quiet}, beat_v2:set(C, K(<<"q">>), <<"qv">>, #{quiet => true})),
    ?assertEqual({ok, <<"qv">>}, beat_v2:get(C, K(<<"q">>))),
    ?assertEqual({ok, ok},
                 beat_v2:set(C, K(<<"d">>), <<"1">>,
                             #{durability => 2, deadline_ms => 5000,
                               idempotency_key => crypto:strong_rand_bytes(16),
                               trace_id => crypto:strong_rand_bytes(16)})),
    ok.

mock_ops_test() ->
    {_Pid, Port} = mock_start(#{}),
    {ok, C} = beat_v2:connect(#{port => Port}),
    ?assertEqual(2, beat_v2:protocol_version(C)),
    Hello = beat_v2:hello(C),
    ?assertEqual(1024, maps:get(max_key, Hello)),
    op_suite(C, <<"erl2">>),
    %% structured errors + partial outcomes (mock triggers)
    ?assertMatch({error, {server, 11, overloaded, not_executed, true, _, _}},
                 beat_v2:set(C, <<"overloaded">>, <<"x">>)),
    {error, {server, 20, unavailable, executed_partial, true, _, Details}} =
        beat_v2:mset(C, [{<<"erl2:x1">>, <<"1">>}, {<<"boom">>, <<"2">>},
                         {<<"erl2:x2">>, <<"3">>}]),
    ?assertEqual(1, maps:get(applied_count, Details)),
    ?assertEqual(<<1>>, maps:get(outcome_bitmap, Details)),
    ?assertEqual({ok, <<"1">>}, beat_v2:get(C, <<"erl2:x1">>)),
    ?assertEqual({ok, undefined}, beat_v2:get(C, <<"erl2:x2">>)),
    {ok, [ok, BatchErr, <<"1">>]} =
        beat_v2:batch(C, [{set, <<"erl2:bp">>, <<"1">>},
                          {set, <<"overloaded">>, <<"x">>},
                          {get, <<"erl2:bp">>}]),
    ?assertMatch({error, {server, 11, overloaded, not_executed, _, _, _}}, BatchErr),
    ok = beat_v2:close(C).

pubsub_test() ->
    {_Pid, Port} = mock_start(#{}),
    {ok, Sub} = beat_v2:connect(#{port => Port}),
    {ok, Pub} = beat_v2:connect(#{port => Port}),
    ?assertEqual({ok, ok}, beat_v2:subscribe(Sub, <<"erl2:news">>)),
    ?assertEqual({ok, 1}, beat_v2:publish(Pub, <<"erl2:news">>, <<"hello">>)),
    ?assertEqual({ok, 1}, beat_v2:publish(Pub, <<"erl2:news">>, <<"world">>)),
    {ok, P1} = beat_v2:recv_push(Sub, 2000),
    {ok, P2} = beat_v2:recv_push(Sub, 2000),
    ?assertEqual({<<"hello">>, 1}, {maps:get(payload, P1), maps:get(seq, P1)}),
    ?assertEqual({<<"world">>, 2}, {maps:get(payload, P2), maps:get(seq, P2)}),
    {ok, Chans} = beat_v2:channels(Pub),
    ?assert(lists:member(<<"erl2:news">>, Chans)),
    ?assertEqual({ok, ok}, beat_v2:unsubscribe(Sub, <<"erl2:news">>)),
    ?assertEqual({ok, 0}, beat_v2:publish(Pub, <<"erl2:news">>, <<"gone">>)),
    %% reconnect resubscribes
    ?assertEqual({ok, ok}, beat_v2:subscribe(Sub, <<"erl2:rc">>)),
    {ok, Sub2} = beat_v2:reconnect(Sub),
    ?assertEqual({ok, 1}, beat_v2:publish(Pub, <<"erl2:rc">>, <<"back">>)),
    {ok, P3} = beat_v2:recv_push(Sub2, 2000),
    ?assertEqual(<<"back">>, maps:get(payload, P3)),
    ok = beat_v2:close(Sub2),
    ok = beat_v2:close(Pub).

pool_test() ->
    {_Pid, Port} = mock_start(#{}),
    {ok, Pool} = beat_v2_pool:start_link(#{port => Port, size => 4}),
    Parent = self(),
    [spawn(fun() ->
                   R = beat_v2_pool:with_client(Pool, fun(C) ->
                       K = <<"erl2:pool", (integer_to_binary(I))/binary>>,
                       {ok, ok} = beat_v2:set(C, K, integer_to_binary(I)),
                       beat_v2:get(C, K)
                   end),
                   Parent ! {done, I, R}
           end) || I <- lists:seq(0, 7)],
    Results = [receive {done, I, R} -> {I, R} end || _ <- lists:seq(0, 7)],
    [?assertEqual({ok, integer_to_binary(I)}, R) || {I, R} <- Results],
    ok = beat_v2_pool:stop(Pool).

validation_test() ->
    {_Pid, Port} = mock_start(#{}),
    {ok, C} = beat_v2:connect(#{port => Port}),
    ?assertMatch({error, {invalid, _}}, beat_v2:get(C, <<"k">>, #{quiet => true})),
    ?assertMatch({error, {invalid, _}},
                 beat_v2:mset(C, [{<<"a">>, <<"1">>}],
                              #{idempotency_key => <<0:128>>})),
    ?assertMatch({error, {invalid, _}}, beat_v2:set(C, <<"k">>, <<"v">>, #{durability => 9})),
    ?assertMatch({error, {invalid, _}}, beat_v2:set(C, binary:copy(<<"k">>, 2000), <<"v">>)),
    ?assertMatch({error, {invalid, _}}, beat_v2:expire(C, <<"k">>, 0)),
    ?assertMatch({error, {invalid, _}}, beat_v2:batch(C, [{subscribe, <<"x">>}])),
    ok = beat_v2:close(C),
    %% feature gating: server without QUIET
    {_P2, Port2} = mock_start(#{features => 16#3FF band (bnot 16#04)}),
    {ok, C2} = beat_v2:connect(#{port => Port2}),
    ?assertMatch({error, {feature, quiet}},
                 beat_v2:set(C2, <<"k">>, <<"v">>, #{quiet => true})),
    ok = beat_v2:close(C2),
    %% required feature missing -> HELLO ERROR FEATURE
    ?assertMatch({error, {server, 5, feature, not_executed, _, _, _}},
                 beat_v2:connect(#{port => Port, features_required => 1 bsl 20})).

batch_more_test() ->
    {_Pid, Port} = mock_start(#{send_cap => 64}),
    {ok, C} = beat_v2:connect(#{port => Port}),
    ?assertEqual(64, maps:get(max_frame_body, beat_v2:hello(C))),
    ?assertEqual({ok, ok}, beat_v2:set(C, <<"a">>, binary:copy(<<"x">>, 32))),
    {ok, Results} = beat_v2:batch(C, lists:duplicate(6, {get, <<"a">>})),
    ?assertEqual(lists:duplicate(6, binary:copy(<<"x">>, 32)), Results),
    ok = beat_v2:close(C).

auth_test() ->
    {_Pid, Port} = mock_start(#{auth_required => true}),
    ?assertMatch({error, {invalid, plaintext_auth_refused}},
                 beat_v2:connect(#{port => Port, auth_token => <<"secret">>})),
    {ok, C} = beat_v2:connect(#{port => Port, auth_token => <<"secret">>,
                                allow_insecure_auth => true}),
    ?assertEqual(true, maps:get(auth_required, beat_v2:hello(C))),
    ?assertEqual({ok, ok}, beat_v2:set(C, <<"k">>, <<"v">>)),
    ok = beat_v2:close(C),
    ?assertMatch({error, {server, 8, unauthenticated, _, _, _, _}},
                 beat_v2:connect(#{port => Port, auth_token => <<"wrong">>,
                                   allow_insecure_auth => true})).

v1_fallback_test() ->
    Parent = self(),
    Pid = spawn(fun() -> v1_mock_init(Parent) end),
    Port = receive {v1_port, Pid, P} -> P end,
    ?assertMatch({error, _},
                 beat_v2:connect(#{port => Port, hello_timeout => 2000})),
    {ok, C} = beat_v2:connect(#{port => Port, fallback_v1 => true,
                                hello_timeout => 2000}),
    ?assertEqual(1, beat_v2:protocol_version(C)),
    ?assertMatch({ok, _}, beat_v2:set(C, <<"k">>, <<"v">>)),
    ?assertEqual({ok, <<"v">>}, beat_v2:get(C, <<"k">>)),
    ?assertEqual({ok, 1}, beat_v2:incr(C, <<"n">>)),
    ?assertMatch({error, {invalid, _}}, beat_v2:hset(C, <<"h">>, <<"f">>, <<"v">>)),
    ok = beat_v2:close(C).

v1_mock_init(Parent) ->
    case ets:info(v1_store) of
        undefined -> ets:new(v1_store, [named_table, public, set]);
        _ -> ets:delete_all_objects(v1_store)
    end,
    {ok, LSock} = gen_tcp:listen(0, [binary, {packet, line}, {active, false},
                                     {reuseaddr, true}, {nodelay, true}]),
    {ok, Port} = inet:port(LSock),
    Parent ! {v1_port, self(), Port},
    v1_accept(LSock).

v1_accept(LSock) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            spawn(fun() -> v1_serve(Sock, true) end),
            v1_accept(LSock);
        {error, _} -> ok
    end.

v1_serve(Sock, First) ->
    case gen_tcp:recv(Sock, 0, 30000) of
        {ok, Line} ->
            case First andalso binary:first(Line) =:= 0 of
                true ->
                    gen_tcp:send(Sock, <<"-ERR unknown command\n">>),
                    v1_serve(Sock, false);
                false ->
                    Parts = binary:split(string:trim(Line), <<" ">>, [global]),
                    case Parts of
                        [<<"PING">>] -> gen_tcp:send(Sock, <<"+PONG\n">>);
                        [<<"SET">>, K, V] ->
                            ets:insert(v1_store, {K, V}),
                            gen_tcp:send(Sock, <<"+OK\n">>);
                        [<<"GET">>, K] ->
                            case ets:lookup(v1_store, K) of
                                [{K, V}] -> gen_tcp:send(Sock, <<"$", V/binary, "\n">>);
                                [] -> gen_tcp:send(Sock, <<"$-1\n">>)
                            end;
                        [<<"INCR">>, K] ->
                            N = ets:update_counter(v1_store, K, 1, {K, 0}),
                            gen_tcp:send(Sock, <<":", (integer_to_binary(N))/binary, "\n">>);
                        [<<"QUIT">>] ->
                            gen_tcp:send(Sock, <<"+OK\n">>),
                            gen_tcp:close(Sock),
                            exit(normal);
                        _ -> gen_tcp:send(Sock, <<"-ERR unknown command\n">>)
                    end,
                    v1_serve(Sock, false)
            end;
        {error, _} -> gen_tcp:close(Sock)
    end.

real_server_test() ->
    case os:getenv("BEAT_V2_ADDR") of
        false ->
            io:format("skip real v2 server (BEAT_V2_ADDR unset; no v2 "
                      "server on origin/main yet)~n"),
            ok;
        Addr ->
            [Host, PortS] = string:split(Addr, ":", all),
            {ok, C} = beat_v2:connect(#{host => Host,
                                        port => list_to_integer(PortS)}),
            op_suite(C, <<"erl2real">>),
            ok = beat_v2:close(C)
    end.
