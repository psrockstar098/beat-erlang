%%%-------------------------------------------------------------------
%%% @doc BEAT Protocol v2.2.1 client for Erlang/OTP (frozen spec
%%% 2026-12-13). Zero dependencies beyond OTP (gen_tcp / ssl).
%%%
%%%   {ok, C} = beat_v2:connect(#{host => "127.0.0.1", port => 5555}),
%%%   ok = beat_v2:set(C, <<"k">>, <<"v">>),
%%%   {ok, <<"v">>} = beat_v2:get(C, <<"k">>).
%%%
%%% Contract: 8-byte header, HAS_ID bit1, HAS_EXT bit4, QUIET/BATCH/
%%% PUSH; HELLO negotiation with directional limits + feature
%%% intersection; errors carry execution_state (not_executed |
%%% maybe_committed | executed_partial | executed_failed) and
%%% maybe_committed mutations are NEVER auto-retried; BATCH is an
%%% envelope, not a transaction; MSET partial outcomes carry
%%% applied_count + outcome_bitmap; idempotency keys are single-key/
%%% single-shard only; durability L0-L3; no compression/QUIC in v2;
%%% AUTH refused on plaintext unless allow_insecure_auth; v1 fallback
%%% only when fallback_v1 => true (never silent, never with auth).
%%%
%%% One connection per handle, driven by the calling process (buffer
%%% state in the process dictionary, detach/attach for pool handoff,
%%% same discipline as the v1 `beat' module). Concurrency via
%%% beat_v2_pool.
%%% @end
%%%-------------------------------------------------------------------
-module(beat_v2).

-export([connect/0, connect/1, reconnect/1, close/1, is_closed/1,
         hello/1, protocol_version/1,
         ping/1, ping/2, get/2, get/3, set/3, set/4, del/2, del/3,
         incr/2, incr/3, incrby/3, incrby/4, decrby/3, decrby/4,
         setctr/3, setctr/4, addset/3, addset/4, delset/3, delset/4,
         hasset/3, card/2, members/2, members/4, expire/3, expire/4,
         ttl/2, setex/4, setex/5, addsetex/4, publish/3, publish/4,
         subscribe/2, psubscribe/2, unsubscribe/1, unsubscribe/2,
         channels/1, channels/2, stats/1, cancel/2,
         hset/4, hget/3, hdel/3, hgetall/2, hlen/2, hincrby/4,
         scan/2, scan/4, mget/2, mget/3, mset/2, mset/3,
         pipeline/2, batch/2, batch/3, recv_push/1, recv_push/2,
         detach/1, attach/2, controlling_process/2]).
%% Codec (exported for golden-vector tests and tooling)
-export([encode_frame/3, encode_frame/5, parse_frame/1, parse_frame/2,
         hello_body/1, parse_hello_reply/1, decode_reply/1,
         decode_reply/2, ext_block/1, all_features/0, feature_bit/1]).

-export_type([client/0, opts/0, error/0, cmd/0, op_opts/0]).

-type client() :: {beat_v2_client, reference(), gen_tcp | ssl, term(), map()}
                | {beat_v1_fallback, term(), map()}.
-type opts() :: map().
-type op_opts() :: #{quiet => boolean(), durability => 0..3,
                     deadline_ms => 0..600000,
                     idempotency_key => binary(), trace_id => binary()}.
-type execution_state() :: not_executed | maybe_committed |
                           executed_partial | executed_failed.
-type error() :: {error, {invalid, term()} | {feature, term()} |
                         {server, integer(), atom(), execution_state(),
                          boolean(), binary(), map()} |
                         {io, term(), execution_state()} |
                         {timeout, execution_state()} | closed |
                         {protocol, term()} | {tls, term()} | pool_exhausted}.
-type cmd() :: tuple().

-define(MAX_VALUE, 1048576).
-define(MAX_FRAME_BODY, 16777216).
-define(MAX_KEY, 1024).
-define(DEFAULT_TIMEOUT, 5000).

all_features() -> 16#3FF.
feature_bit(batch) -> 1 bsl 0;
feature_bit(push_same_conn) -> 1 bsl 1;
feature_bit(quiet) -> 1 bsl 2;
feature_bit(has_id) -> 1 bsl 3;
feature_bit(deadline) -> 1 bsl 4;
feature_bit(idempotency) -> 1 bsl 5;
feature_bit(durability_levels) -> 1 bsl 6;
feature_bit(auth) -> 1 bsl 7;
feature_bit(hash_ops) -> 1 bsl 8;
feature_bit(mget_mset) -> 1 bsl 9.

opcode(hello) -> 16#00; opcode(ping) -> 16#01; opcode(get) -> 16#02;
opcode(set) -> 16#03; opcode(del) -> 16#04; opcode(incr) -> 16#05;
opcode(incrby) -> 16#06; opcode(decrby) -> 16#07; opcode(setctr) -> 16#08;
opcode(addset) -> 16#09; opcode(delset) -> 16#0A; opcode(hasset) -> 16#0B;
opcode(card) -> 16#0C; opcode(members) -> 16#0D; opcode(expire) -> 16#0E;
opcode(ttl) -> 16#0F; opcode(setex) -> 16#10; opcode(addsetex) -> 16#11;
opcode(publish) -> 16#12; opcode(subscribe) -> 16#13;
opcode(psubscribe) -> 16#14; opcode(unsubscribe) -> 16#15;
opcode(channels) -> 16#16; opcode(batch) -> 16#17; opcode(stats) -> 16#18;
opcode(auth) -> 16#19; opcode(quit) -> 16#1A; opcode(cancel) -> 16#1B;
opcode(hset) -> 16#20; opcode(hget) -> 16#21; opcode(hdel) -> 16#22;
opcode(hgetall) -> 16#23; opcode(hlen) -> 16#24; opcode(hincrby) -> 16#25;
opcode(scan) -> 16#26; opcode(mget) -> 16#27; opcode(mset) -> 16#28.

write_ops() -> [set, del, incr, incrby, decrby, setctr, addset, delset,
                expire, setex, addsetex, hset, hdel, hincrby, mset].
idempotent_ops() -> [set, del, incr, incrby, decrby, setctr, addset,
                     delset, expire, setex, addsetex, hset, hdel, hincrby].

error_name(1) -> malformed; error_name(2) -> unknown_op;
error_name(3) -> unknown_extension; error_name(4) -> version;
error_name(5) -> feature; error_name(6) -> not_negotiated;
error_name(7) -> already_negotiated; error_name(8) -> unauthenticated;
error_name(9) -> forbidden; error_name(10) -> too_large;
error_name(11) -> overloaded; error_name(12) -> deadline_exceeded;
error_name(13) -> cancelled; error_name(14) -> type_error;
error_name(15) -> overflow; error_name(16) -> idempotency_conflict;
error_name(17) -> in_progress; error_name(18) -> durability_unsupported;
error_name(19) -> cursor_expired; error_name(20) -> unavailable;
error_name(21) -> internal; error_name(_) -> unknown.

%%%===================================================================
%%% Codec
%%%===================================================================

tlv(Type, Val) -> <<Type:8, (byte_size(Val)):16/little, Val/binary>>.

ext_block(Opts) ->
    Tlvs = iolist_to_binary(
             [case maps:get(durability, Opts, undefined) of
                  undefined -> <<>>; D -> tlv(16#01, <<D:8>>) end,
              case maps:get(deadline_ms, Opts, undefined) of
                  undefined -> <<>>; Ms -> tlv(16#02, <<Ms:32/little>>) end,
              case maps:get(idempotency_key, Opts, undefined) of
                  undefined -> <<>>; K -> tlv(16#03, K) end,
              case maps:get(trace_id, Opts, undefined) of
                  undefined -> <<>>; T -> tlv(16#04, T) end]),
    case Tlvs of
        <<>> -> undefined;
        _ -> <<(2 + byte_size(Tlvs)):16/little, Tlvs/binary>>
    end.

encode_frame(Op, Key, Args) -> encode_frame(Op, Key, Args, false, undefined).

encode_frame(Op, Key, Args, Quiet, Ext) ->
    encode_frame_id(Op, Key, Args, Quiet, Ext, undefined).

encode_frame_id(Op, Key, Args, Quiet, Ext, Id) ->
    ExtBin = case Ext of undefined -> <<>>; _ -> Ext end,
    Body = <<ExtBin/binary, Key/binary, Args/binary>>,
    Flags = (case Quiet of true -> 16#01; false -> 0 end)
        bor (case Id of undefined -> 0; _ -> 16#02 end)
        bor (case Op of 16#17 -> 16#04; _ -> 0 end)
        bor (case Ext of undefined -> 0; _ -> 16#10 end),
    IdBin = case Id of undefined -> <<>>; _ -> <<Id:32/little>> end,
    <<Op:8, Flags:8, (byte_size(Key)):16/little,
      (byte_size(Body)):32/little, IdBin/binary, Body/binary>>.

hello_body(Opts) ->
    Supported = maps:get(features_supported, Opts, all_features()),
    Required = maps:get(features_required, Opts, 0),
    MaxFb = maps:get(max_frame_body_recv, Opts, ?MAX_FRAME_BODY),
    MaxVal = maps:get(max_value_recv, Opts, ?MAX_VALUE),
    MaxPush = maps:get(max_push_payload_recv, Opts, 262144),
    ClientId = maps:get(client_id, Opts, <<0:128>>),
    Fixed = <<2:16/little, 2:16/little, Supported:32/little,
              Required:32/little, MaxFb:32/little, MaxVal:32/little,
              MaxPush:32/little, ClientId:16/binary>>,
    Tlvs = iolist_to_binary(
             [case maps:get(client_name, Opts, undefined) of
                  undefined -> <<>>; N -> tlv(16#01, to_bin(N)) end,
              tlv(16#02, to_bin(maps:get(sdk_name, Opts, <<"beat-erlang">>))),
              tlv(16#03, to_bin(maps:get(sdk_version, Opts, <<"2.2.1">>)))]),
    <<Fixed/binary, Tlvs/binary>>.

%% Parse one frame. {ok, Frame, Rest} | incomplete | {error, protocol}
%% Frame = #{type, flags, hint, id, ext, body} (body after ext block).
parse_frame(Bin) -> parse_frame(Bin, ?MAX_FRAME_BODY).

parse_frame(Bin, _MaxBody) when byte_size(Bin) < 8 -> incomplete;
parse_frame(<<Type:8, Flags:8, Hint:16/little, BodyLen:32/little,
              Rest/binary>>, MaxBody) ->
    if Flags band 16#E8 =/= 0 -> {error, {protocol, reserved_flags}};
       BodyLen > MaxBody -> {error, {protocol, body_too_large}};
       true ->
           IdLen = case Flags band 16#02 of 0 -> 0; _ -> 4 end,
           case Rest of
               <<IdBin:IdLen/binary, Body:BodyLen/binary, Tail/binary>> ->
                   Id = case IdBin of
                            <<>> -> undefined;
                            <<I:32/little>> -> I
                        end,
                   case Flags band 16#10 of
                       0 -> {ok, #{type => Type, flags => Flags, hint => Hint,
                                   id => Id, ext => undefined, body => Body}, Tail};
                       _ -> parse_ext_frame(Type, Flags, Hint, Id, Body, Tail)
                   end;
               _ -> incomplete
           end
    end.

parse_ext_frame(_T, _F, _H, _Id, Body, _Tail) when byte_size(Body) < 2 ->
    {error, {protocol, ext_truncated}};
parse_ext_frame(Type, Flags, Hint, Id,
                <<ExtLen:16/little, Rest/binary>> = Body, Tail) ->
    if ExtLen < 2 orelse ExtLen > byte_size(Body) ->
           {error, {protocol, ext_len}};
       true ->
           ExtBytes = binary:part(Rest, 0, ExtLen - 2),
           Payload = binary:part(Body, ExtLen, byte_size(Body) - ExtLen),
           case parse_ext(ExtBytes, #{}) of
               {ok, Ext} ->
                   {ok, #{type => Type, flags => Flags, hint => Hint,
                          id => Id, ext => Ext, body => Payload}, Tail};
               Err -> Err
           end
    end.

parse_ext(<<>>, Acc) -> {ok, Acc};
parse_ext(<<Type:8, Len:16/little, Rest/binary>>, Acc) ->
    case Rest of
        <<Val:Len/binary, Tail/binary>> ->
            case ext_value(Type, Val) of
                {ok, K, V} -> parse_ext(Tail, Acc#{K => V});
                skip -> parse_ext(Tail, Acc);
                Err -> Err
            end;
        _ -> {error, {protocol, ext_tlv_overrun}}
    end;
parse_ext(_, _) -> {error, {protocol, ext_tlv_truncated}}.

ext_value(16#41, <<V:8>>) -> {ok, durability_achieved, V};
ext_value(16#42, <<V:32/little>>) -> {ok, applied_count, V};
ext_value(16#43, <<V:8>>) -> {ok, deduped, V =:= 1};
ext_value(16#44, <<V:64/little>>) -> {ok, server_epoch, V};
ext_value(16#45, Val) -> {ok, outcome_bitmap, Val};
ext_value(Type, _) when Type >= 16#80 -> {error, {protocol, critical_ext}};
ext_value(_, _) -> skip.

parse_hello_reply(Body) when byte_size(Body) < 50 ->
    {error, {protocol, hello_short}};
parse_hello_reply(<<Proto:16/little, Features:32/little, MaxKey:32/little,
                    MaxValue:32/little, MaxFb:32/little,
                    MaxBatch:32/little, MaxInflightF:32/little,
                    MaxInflightB:32/little, MaxPush:32/little,
                    DefDur:8, MaxDur:8, AuthReq:8, _Res:8,
                    Epoch:64/little, IdemWin:32/little, Tlvs/binary>>) ->
    Base = #{proto => Proto, features => Features, max_key => MaxKey,
             max_value => MaxValue, max_frame_body => MaxFb,
             max_batch_ops => MaxBatch,
             max_inflight_frames => MaxInflightF,
             max_inflight_bytes => MaxInflightB,
             max_push_payload => MaxPush, default_durability => DefDur,
             max_durability => MaxDur, auth_required => AuthReq =:= 1,
             server_epoch => Epoch, idempotency_window_ms => IdemWin,
             max_frame_body_to_server => ?MAX_FRAME_BODY,
             max_value_to_server => ?MAX_VALUE},
    hello_tlvs(Tlvs, Base).

hello_tlvs(<<>>, Acc) -> {ok, Acc};
hello_tlvs(<<Type:8, Len:16/little, Rest/binary>>, Acc) ->
    case Rest of
        <<Val:Len/binary, Tail/binary>> ->
            Acc2 = case Type of
                       16#41 -> Acc#{node_id => Val};
                       16#42 -> Acc#{server_version => Val};
                       16#43 -> <<V:32/little>> = Val,
                                Acc#{max_frame_body_to_server => V};
                       16#44 -> <<V:32/little>> = Val,
                                Acc#{max_value_to_server => V};
                       _ -> Acc
                   end,
            hello_tlvs(Tail, Acc2);
        _ -> {error, {protocol, hello_tlv}}
    end;
hello_tlvs(_, _) -> {error, {protocol, hello_tlv}}.

%% Decode reply frame to value. {ok, Val} | {error, ServerErrorTuple}
%% | {push, PushMap} | {error, {protocol, _}}
decode_reply(Frame) -> decode_reply(Frame, false).

decode_reply(#{type := 16#00}, _) -> {ok, ok};
decode_reply(#{type := 16#01, body := Body}, _) -> {ok, Body};
decode_reply(#{type := 16#02, body := <<V:64/little-signed>>}, _) -> {ok, V};
decode_reply(#{type := 16#02}, _) -> {error, {protocol, int_body}};
decode_reply(#{type := 16#03, body := <<0>>}, _) -> {ok, false};
decode_reply(#{type := 16#03, body := <<1>>}, _) -> {ok, true};
decode_reply(#{type := 16#03}, _) -> {error, {protocol, bool_body}};
decode_reply(#{type := 16#04}, _) -> {ok, undefined};
decode_reply(#{type := 16#05, body := Body}, true) ->
    case Body of
        <<Cursor:64/little, Arr/binary>> ->
            case decode_array(Arr) of
                {ok, Vals} -> {ok, {Cursor, Vals}};
                Err -> Err
            end;
        _ -> {error, {protocol, cursor_reply}}
    end;
decode_reply(#{type := 16#05, body := Body}, false) -> decode_array(Body);
decode_reply(#{type := 16#06, body := Body}, _) -> decode_map(Body);
decode_reply(#{type := 16#07} = Frame, _) -> {error, decode_error(Frame)};
decode_reply(#{type := 16#08, body := Body}, _) -> decode_push(Body);
decode_reply(#{type := T}, _) -> {error, {protocol, {reply_type, T}}}.

decode_element(<<Tag:8, Len:32/little, Rest/binary>>) ->
    case Rest of
        <<Payload:Len/binary, Tail/binary>> ->
            Val = case {Tag, Payload} of
                      {0, <<>>} -> undefined;
                      {1, P} -> P;
                      {2, <<V:64/little-signed>>} -> V;
                      {3, <<0>>} -> false;
                      {3, <<1>>} -> true;
                      _ -> error
                  end,
            case Val of
                error -> {error, {protocol, element}};
                _ -> {ok, Val, Tail}
            end;
        _ -> {error, {protocol, element_overrun}}
    end;
decode_element(_) -> {error, {protocol, element_truncated}}.

decode_array(<<Count:32/little, Rest/binary>>) when Count =< 40000 ->
    decode_elems(Count, Rest, []);
decode_array(_) -> {error, {protocol, array}}.

decode_elems(0, <<>>, Acc) -> {ok, lists:reverse(Acc)};
decode_elems(0, _, _) -> {error, {protocol, array_tiling}};
decode_elems(N, Bin, Acc) ->
    case decode_element(Bin) of
        {ok, V, Tail} -> decode_elems(N - 1, Tail, [V | Acc]);
        Err -> Err
    end.

decode_map(<<Count:32/little, Rest/binary>>) when Count =< 40000 ->
    decode_entries(Count, Rest, #{});
decode_map(_) -> {error, {protocol, map}}.

decode_entries(0, <<>>, Acc) -> {ok, Acc};
decode_entries(0, _, _) -> {error, {protocol, map_tiling}};
decode_entries(N, <<KLen:16/little, Rest/binary>>, Acc) ->
    case Rest of
        <<Key:KLen/binary, Tail/binary>> ->
            case maps:is_key(Key, Acc) of
                true -> {error, {protocol, dup_map_key}};
                false ->
                    case decode_element(Tail) of
                        {ok, V, Tail2} ->
                            decode_entries(N - 1, Tail2, Acc#{Key => V});
                        Err -> Err
                    end
            end;
        _ -> {error, {protocol, map_key}}
    end;
decode_entries(_, _, _) -> {error, {protocol, map_truncated}}.

decode_error(#{body := Body} = Frame) ->
    case Body of
        <<Code:16/little, State:8, Retryable:8, DLen:16/little,
          Rest/binary>> when byte_size(Rest) >= DLen ->
            <<Details:DLen/binary, Msg/binary>> = Rest,
            D0 = error_details(Details, #{}),
            D = case maps:get(ext, Frame, undefined) of
                    undefined -> D0;
                    Ext -> maps:merge(
                             maps:with([applied_count, outcome_bitmap], Ext),
                             D0)
                end,
            {server, Code, error_name(Code), state_atom(State),
             Retryable =:= 1, Msg, D};
        _ -> {protocol, error_body}
    end.

state_atom(0) -> not_executed;
state_atom(1) -> maybe_committed;
state_atom(2) -> executed_partial;
state_atom(3) -> executed_failed;
state_atom(_) -> maybe_committed.

error_details(<<>>, Acc) -> Acc;
error_details(<<Type:8, Len:16/little, Rest/binary>>, Acc) ->
    case Rest of
        <<Val:Len/binary, Tail/binary>> ->
            Acc2 = case Type of
                       16#01 -> <<V:32/little>> = Val, Acc#{applied_count => V};
                       16#02 -> <<V:32/little>> = Val, Acc#{missing_features => V};
                       16#03 -> Acc#{limit_name => Val};
                       16#04 -> <<V:64/little>> = Val, Acc#{limit_value => V};
                       16#05 -> <<V:32/little>> = Val, Acc#{target_id => V};
                       16#06 -> Acc#{outcome_bitmap => Val};
                       16#07 -> Acc#{trace_id => Val};
                       _ -> Acc
                   end,
            error_details(Tail, Acc2);
        _ -> Acc
    end;
error_details(_, Acc) -> Acc.

decode_push(<<CLen:16/little, Rest/binary>>) ->
    case Rest of
        <<Channel:CLen/binary, PLen:16/little, Rest2/binary>> ->
            case Rest2 of
                <<Pattern:PLen/binary, Seq:64/little, Epoch:64/little,
                  Payload/binary>> ->
                    {push, #{channel => Channel,
                             pattern => case PLen of 0 -> undefined;
                                                     _ -> Pattern end,
                             seq => Seq, epoch => Epoch,
                             payload => Payload}};
                _ -> {error, {protocol, push}}
            end;
        _ -> {error, {protocol, push}}
    end;
decode_push(_) -> {error, {protocol, push}}.

%%%===================================================================
%%% Connect / HELLO / fallback / reconnect
%%%===================================================================

connect() -> connect(#{}).

connect(Opts0) ->
    Opts = normalize(Opts0),
    case maps:get(auth_token, Opts, undefined) of
        undefined -> dial(Opts);
        _Token ->
            case maps:get(tls, Opts, false) of
                false ->
                    case maps:get(allow_insecure_auth, Opts, false) of
                        true -> dial(Opts);
                        false -> {error, {invalid, plaintext_auth_refused}}
                    end;
                _ -> dial(Opts)
            end
    end.

dial(Opts) ->
    Host = host_string(maps:get(host, Opts, "127.0.0.1")),
    Port = maps:get(port, Opts, 5555),
    Timeout = maps:get(timeout, Opts, ?DEFAULT_TIMEOUT),
    SockOpts = [binary, {packet, raw}, {active, false}, {nodelay, true},
                {buffer, 131072}, {recbuf, 131072}, {sndbuf, 131072}],
    Conn = case maps:get(tls, Opts, false) of
               false -> {gen_tcp, gen_tcp:connect(Host, Port, SockOpts, Timeout)};
               TlsOpts ->
                   ok = ensure_ssl(),
                   {ssl, ssl:connect(Host, Port,
                                     SockOpts ++ build_ssl_opts(Host, normalize(TlsOpts)),
                                     Timeout)}
           end,
    case Conn of
        {Mod, {ok, Sock}} ->
            Ref = make_ref(),
            put({beat_v2, Ref}, {<<>>, [], #{}, undefined}),
            C = {beat_v2_client, Ref, Mod, Sock, Opts#{host => Host, port => Port}},
            case negotiate(C) of
                ok ->
                    case maps:get(auth_token, Opts, undefined) of
                        undefined -> {ok, C};
                        Token ->
                            case call(C, auth, [Token], #{}) of
                                {ok, ok} -> {ok, C};
                                {error, _} = Err -> close(C), Err
                            end
                    end;
                {error, _} = Err ->
                    close(C),
                    case maps:get(fallback_v1, Opts, false) andalso
                         maps:get(auth_token, Opts, undefined) =:= undefined of
                        true -> fallback_v1(Opts);
                        false -> Err
                    end
            end;
        {_, {error, timeout}} -> {error, {timeout, not_executed}};
        {gen_tcp, {error, Reason}} -> {error, {io, Reason, not_executed}};
        {ssl, {error, Reason}} -> {error, {tls, Reason}}
    end.

fallback_v1(Opts) ->
    V1Opts = maps:with([host, port, timeout, tls], Opts),
    case beat:connect(V1Opts) of
        {ok, V1} -> {ok, {beat_v1_fallback, V1, Opts}};
        {error, _} = Err -> Err
    end.

negotiate({beat_v2_client, Ref, Mod, Sock, Opts} = C) ->
    Wire = encode_frame(opcode(hello), <<>>, hello_body(Opts)),
    case Mod:send(Sock, Wire) of
        ok ->
            HelloTimeout = maps:get(hello_timeout, Opts,
                                    maps:get(timeout, Opts, ?DEFAULT_TIMEOUT)),
            case read_frame(C, HelloTimeout, not_executed, true) of
                {ok, #{type := 16#00, body := Body}} ->
                    case parse_hello_reply(Body) of
                        {ok, Hello} ->
                            case maps:get(proto, Hello) of
                                2 ->
                                    {Buf, Pushes, Subs, _} = get({beat_v2, Ref}),
                                    put({beat_v2, Ref}, {Buf, Pushes, Subs, Hello}),
                                    ok;
                                P -> {error, {protocol, {proto_selected, P}}}
                            end;
                        Err -> Err
                    end;
                {ok, #{type := 16#07} = Frame} ->
                    {error, decode_error(Frame)};
                {ok, #{type := T}} -> {error, {protocol, {hello_reply, T}}};
                {error, _} = Err -> Err
            end;
        {error, Reason} -> {error, {io, Reason, not_executed}}
    end.

%% Redial + HELLO + resubscribe. Never replays writes.
reconnect({beat_v1_fallback, V1, Opts}) ->
    _ = beat:close(V1),
    connect(Opts);
reconnect({beat_v2_client, Ref, _, _, Opts} = C) ->
    Subs = case get({beat_v2, Ref}) of
               {_, _, S, _} -> S;
               _ -> #{}
           end,
    _ = close(C),
    erase({beat_v2, Ref}),
    case connect(Opts) of
        {ok, C2} ->
            maps:foreach(fun(Ch, Kind) ->
                                 case Kind of
                                     exact -> subscribe(C2, Ch);
                                     pattern -> psubscribe(C2, Ch)
                                 end
                         end, Subs),
            {ok, C2};
        Err -> Err
    end.

close({beat_v1_fallback, V1, _}) -> beat:close(V1);
close({beat_v2_client, Ref, Mod, Sock, _} = C) ->
    case get({beat_v2, Ref}) of
        closed -> ok;
        _ ->
            _ = (catch call(C, quit, [], #{})),
            _ = (catch Mod:close(Sock)),
            erase({beat_v2_prep, Ref}),
            put({beat_v2, Ref}, closed),
            ok
    end.

is_closed({beat_v1_fallback, V1, _}) -> beat:is_closed(V1);
is_closed({beat_v2_client, Ref, _, _, _}) -> get({beat_v2, Ref}) =:= closed.

hello({beat_v1_fallback, _, _}) -> undefined;
hello({beat_v2_client, Ref, _, _, _}) ->
    case get({beat_v2, Ref}) of
        {_, _, _, H} -> H;
        _ -> undefined
    end.

protocol_version({beat_v1_fallback, _, _}) -> 1;
protocol_version(_) -> 2.

%% Detached state carries the prepared-frame cache too, so a pool
%% borrower keeps hot frames across checkouts instead of rebuilding.
detach({beat_v2_client, Ref, _, _, _} = C) ->
    State = get({beat_v2, Ref}),
    Prep = get({beat_v2_prep, Ref}),
    Last = {get({beat_v2_last_wire, Ref}), get({beat_v2_last_fast, Ref})},
    erase({beat_v2, Ref}),
    erase({beat_v2_prep, Ref}),
    erase({beat_v2_last_wire, Ref}),
    erase({beat_v2_last_fast, Ref}),
    {C, {beat_v2_detached, State, Prep, Last}}.

attach({beat_v2_client, Ref, _, _, _} = C,
       {beat_v2_detached, State, Prep, {LastWire, LastFast}}) ->
    put({beat_v2, Ref}, State),
    case Prep of
        undefined -> erase({beat_v2_prep, Ref});
        _ -> put({beat_v2_prep, Ref}, Prep)
    end,
    case LastWire of
        undefined -> erase({beat_v2_last_wire, Ref});
        _ -> put({beat_v2_last_wire, Ref}, LastWire)
    end,
    case LastFast of
        undefined -> erase({beat_v2_last_fast, Ref});
        _ -> put({beat_v2_last_fast, Ref}, LastFast)
    end,
    C;
attach({beat_v2_client, Ref, _, _, _} = C, State) ->
    put({beat_v2, Ref}, State),
    C.

%%%===================================================================
%%% Operations
%%%===================================================================

ping(C) -> ping(C, undefined).
ping(C, Payload) -> call(C, ping, [Payload], #{}).
get(C, K) -> get(C, K, #{}).
get(C, K, O) -> call(C, get, [K], O).
set(C, K, V) -> set(C, K, V, #{}).
set(C, K, V, O) -> call(C, set, [K, V], O).
del(C, K) -> del(C, K, #{}).
del(C, K, O) -> call(C, del, [K], O).
incr(C, K) -> incr(C, K, #{}).
incr(C, K, O) -> call(C, incr, [K], O).
incrby(C, K, D) -> incrby(C, K, D, #{}).
incrby(C, K, D, O) -> call(C, incrby, [K, D], O).
decrby(C, K, D) -> decrby(C, K, D, #{}).
decrby(C, K, D, O) -> call(C, decrby, [K, D], O).
setctr(C, K, V) -> setctr(C, K, V, #{}).
setctr(C, K, V, O) -> call(C, setctr, [K, V], O).
addset(C, K, M) -> addset(C, K, M, #{}).
addset(C, K, M, O) -> call(C, addset, [K, M], O).
delset(C, K, M) -> delset(C, K, M, #{}).
delset(C, K, M, O) -> call(C, delset, [K, M], O).
hasset(C, K, M) -> call(C, hasset, [K, M], #{}).
card(C, K) -> call(C, card, [K], #{}).
members(C, K) -> members(C, K, 0, 1000).
members(C, K, Cursor, Count) -> call(C, members, [K, Cursor, Count], #{}).
expire(C, K, TtlMs) -> expire(C, K, TtlMs, #{}).
expire(C, K, TtlMs, O) -> call(C, expire, [K, TtlMs], O).
ttl(C, K) -> call(C, ttl, [K], #{}).
setex(C, K, TtlMs, V) -> setex(C, K, TtlMs, V, #{}).
setex(C, K, TtlMs, V, O) -> call(C, setex, [K, TtlMs, V], O).
addsetex(C, K, TtlMs, M) -> call(C, addsetex, [K, TtlMs, M], #{}).
publish(C, Ch, Msg) -> publish(C, Ch, Msg, #{}).
publish(C, Ch, Msg, O) -> call(C, publish, [Ch, Msg], O).
channels(C) -> channels(C, undefined).
channels(C, Pattern) -> call(C, channels, [Pattern], #{}).
stats(C) -> call(C, stats, [], #{}).
cancel(C, TargetId) -> call(C, cancel, [TargetId], #{}).
hset(C, K, F, V) -> call(C, hset, [K, F, V], #{}).
hget(C, K, F) -> call(C, hget, [K, F], #{}).
hdel(C, K, F) -> call(C, hdel, [K, F], #{}).
hgetall(C, K) -> call(C, hgetall, [K], #{}).
hlen(C, K) -> call(C, hlen, [K], #{}).
hincrby(C, K, F, D) -> call(C, hincrby, [K, F, D], #{}).
scan(C, Prefix) -> scan(C, Prefix, 0, 1000).
scan(C, Prefix, Cursor, Count) -> call(C, scan, [Prefix, Cursor, Count], #{}).
mget(C, Keys) -> mget(C, Keys, #{}).
mget(C, Keys, O) -> call(C, mget, [Keys], O).
mset(C, Pairs) -> mset(C, Pairs, #{}).
mset(C, Pairs, O) -> call(C, mset, [Pairs], O).

subscribe(C, Channel) ->
    case call(C, subscribe, [Channel], #{}) of
        {ok, ok} = R -> track_sub(C, Channel, exact), R;
        Other -> Other
    end.

psubscribe(C, Pattern) ->
    case call(C, psubscribe, [Pattern], #{}) of
        {ok, ok} = R -> track_sub(C, Pattern, pattern), R;
        Other -> Other
    end.

unsubscribe(C) -> unsubscribe(C, undefined).
unsubscribe(C, Channel) ->
    case call(C, unsubscribe, [Channel], #{}) of
        {ok, ok} = R -> untrack_sub(C, Channel), R;
        Other -> Other
    end.

track_sub({beat_v2_client, Ref, _, _, _}, Ch, Kind) ->
    {Buf, Pushes, Subs, Hello} = get({beat_v2, Ref}),
    put({beat_v2, Ref}, {Buf, Pushes, Subs#{to_bin(Ch) => Kind}, Hello});
track_sub(_, _, _) -> ok.

untrack_sub({beat_v2_client, Ref, _, _, _}, undefined) ->
    {Buf, Pushes, _Subs, Hello} = get({beat_v2, Ref}),
    put({beat_v2, Ref}, {Buf, Pushes, #{}, Hello});
untrack_sub({beat_v2_client, Ref, _, _, _}, Ch) ->
    {Buf, Pushes, Subs, Hello} = get({beat_v2, Ref}),
    put({beat_v2, Ref}, {Buf, Pushes, maps:remove(to_bin(Ch), Subs), Hello});
untrack_sub(_, _) -> ok.

recv_push(C) -> recv_push(C, ?DEFAULT_TIMEOUT).
recv_push({beat_v1_fallback, _, _}, _) -> {error, {invalid, v1_fallback}};
recv_push({beat_v2_client, Ref, _, _, Opts} = C, Timeout) ->
    case get({beat_v2, Ref}) of
        closed -> {error, closed};
        {Buf, [Push | Rest], Subs, Hello} ->
            put({beat_v2, Ref}, {Buf, Rest, Subs, Hello}),
            {ok, Push};
        _ ->
            T = case Timeout of
                    undefined -> maps:get(timeout, Opts, ?DEFAULT_TIMEOUT);
                    _ -> Timeout
                end,
            case read_frame(C, T, not_executed, false) of
                {ok, #{type := 16#08} = Frame} ->
                    case decode_reply(Frame) of
                        {push, Push} -> {ok, Push};
                        Err -> Err
                    end;
                {ok, _} -> {error, {protocol, reply_while_waiting_push}};
                {error, _} = Err -> Err
            end
    end.

%% Pipeline: N frames one write, FIFO replies. Cmds are tuples
%% {Op, Args...} or {Op, Args..., OptsMap}.
pipeline({beat_v1_fallback, _, _} = C, Cmds) ->
    {ok, [case cmd_call(C, Cmd) of {ok, V} -> V; {error, _} = E -> E end
          || Cmd <- Cmds]};
pipeline(C, Cmds) ->
    case prepared_wire(C, Cmds, pipeline) of
        {ok, Wire} ->
            case send_wire(C, Wire, maybe_committed) of
                ok ->
                    case read_replies_fast(C, length(Cmds), []) of
                        {ok, Results} -> {ok, Results};
                        {error, _} = Err -> Err
                    end;
                {error, _} = Err -> Err
            end;
        none ->
    case build_cmds(C, Cmds, false) of
        {ok, Built} ->
            Wire = iolist_to_binary([W || {W, _, _} <- Built]),
            case send_wire(C, Wire, maybe_committed) of
                ok ->
                    Results = [case Quiet of
                                   true -> quiet;
                                   false ->
                                       case read_reply(C, Cursor) of
                                           {ok, V} -> V;
                                           {error, _} = E -> E
                                       end
                               end || {_, Quiet, Cursor} <- Built],
                    {ok, Results};
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end
    end.

%% BATCH envelope: per-op results/errors in place, not atomic.
batch(C, Cmds) -> batch(C, Cmds, #{}).

batch({beat_v1_fallback, _, _}, _, _) -> {error, {invalid, v1_fallback}};
batch(C, Cmds, OuterOpts) when map_size(OuterOpts) =:= 0 ->
    case prepared_wire(C, Cmds, batch) of
        {ok, Wire} ->
            case send_wire(C, Wire, maybe_committed) of
                ok -> read_batch_fast(C, length(Cmds), []);
                {error, _} = Err -> Err
            end;
        none -> batch_generic(C, Cmds, OuterOpts)
    end;
batch(C, Cmds, OuterOpts) ->
    batch_generic(C, Cmds, OuterOpts).

batch_generic(C, Cmds, OuterOpts) ->
    Hello = hello(C),
    case Hello =/= undefined andalso
         (maps:get(features, Hello) band feature_bit(batch)) =:= 0 of
        true -> {error, {feature, batch}};
        false ->
            case build_cmds(C, Cmds, true) of
                {ok, Built} ->
                    Ext = ext_block(OuterOpts),
                    Wire = encode_frame(opcode(batch), <<>>,
                                        iolist_to_binary([W || {W, _, _} <- Built]),
                                        false, Ext),
                    case send_wire(C, Wire, maybe_committed) of
                        ok -> read_batch_reply(C, Built, []);
                        {error, _} = Err -> Err
                    end;
                {error, _} = Err -> Err
            end
    end.

read_batch_reply(C, Built, Acc) ->
    Timeout = timeout_of(C),
    case read_frame(C, Timeout, maybe_committed, false) of
        {ok, #{type := 16#08} = Frame} ->
            stash_push(C, Frame),
            read_batch_reply(C, Built, Acc);
        {ok, #{type := 16#09, flags := Flags, body := Body}} ->
            case decode_batch_slots(Body, []) of
                {ok, Slots} ->
                    Acc2 = Acc ++ Slots,
                    case Flags band 16#04 of
                        0 -> finish_batch(Built, Acc2);
                        _ -> read_batch_reply(C, Built, Acc2)
                    end;
                {error, _} = Err -> Err
            end;
        {ok, #{type := T}} -> {error, {protocol, {expected_batch_reply, T}}};
        {error, _} = Err -> Err
    end.

finish_batch(Built, Slots) ->
    Expected = [{Q, Cur} || {_, Q, Cur} <- Built, not Q],
    case length(Slots) =:= length(Expected) of
        false -> {error, {protocol, batch_slot_count}};
        true ->
            {ok, [case decode_reply(Slot, Cur) of
                      {ok, V} -> V;
                      {error, _} = E -> E
                  end || {Slot, {_, Cur}} <- lists:zip(Slots, Expected)]}
    end.

decode_batch_slots(<<>>, Acc) -> {ok, lists:reverse(Acc)};
decode_batch_slots(Bin, Acc) ->
    case parse_frame(Bin) of
        {ok, #{type := 16#09}, _} -> {error, {protocol, nested_batch_reply}};
        {ok, Frame, Rest} -> decode_batch_slots(Rest, [Frame | Acc]);
        incomplete -> {error, {protocol, batch_slot_truncated}};
        {error, _} = Err -> Err
    end.

%%%===================================================================
%%% Call machinery
%%%===================================================================

cmd_call(C, Cmd) ->
    [Op | Rest] = tuple_to_list(Cmd),
    {Args, Opts} = case Rest of
                       [] -> {[], #{}};
                       _ ->
                           case lists:last(Rest) of
                               M when is_map(M) -> {lists:droplast(Rest), M};
                               _ -> {Rest, #{}}
                           end
                   end,
    call(C, Op, Args, Opts).

build_cmds(C, Cmds, InBatch) ->
    build_cmds(C, Cmds, InBatch, []).

build_cmds(_, [], _, Acc) -> {ok, lists:reverse(Acc)};
build_cmds(C, [Cmd | Rest], InBatch, Acc) ->
    [Op | Args0] = tuple_to_list(Cmd),
    {Args, Opts} = case Args0 of
                       [] -> {[], #{}};
                       _ ->
                           case lists:last(Args0) of
                               M when is_map(M) -> {lists:droplast(Args0), M};
                               _ -> {Args0, #{}}
                           end
                   end,
    case build_op(C, Op, Args, Opts, InBatch) of
        {ok, Wire, Cursor} ->
            build_cmds(C, Rest, InBatch,
                       [{Wire, maps:get(quiet, Opts, false), Cursor} | Acc]);
        {error, _} = Err -> Err
    end.

call({beat_v1_fallback, V1, _}, Op, Args, _Opts) ->
    v1_call(V1, Op, Args);
call(C, Op, Args, Opts) when map_size(Opts) =:= 0,
                             (Op =:= get orelse Op =:= set orelse
                              Op =:= incr orelse Op =:= del orelse
                              Op =:= publish) ->
    fast_call(C, Op, Args);
call(C, Op, Args, Opts) ->
    case build_op(C, Op, Args, Opts, false) of
        {ok, Wire, Cursor} ->
            Mutation = lists:member(Op, write_ops()) orelse Op =:= publish,
            State = case Mutation of true -> maybe_committed;
                                     false -> not_executed end,
            case send_wire(C, Wire, State) of
                ok ->
                    case maps:get(quiet, Opts, false) of
                        true -> {ok, quiet};
                        false -> read_reply(C, Cursor)
                    end;
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end.

%%%===================================================================
%%% Fast path: prepared frames + binary-pattern reply decode.
%%% Repeated identical hot ops skip validation/building (a cache hit
%%% means these exact args already validated); replies
%%% OK/VALUE/INT/BOOL/NULL with no ext decode straight from the
%%% buffer binary. Anything else uses the generic path.
%%%===================================================================

prep_get(Ref) ->
    case get({beat_v2_prep, Ref}) of
        undefined -> #{};
        M -> M
    end.

prep_put(Ref, Key, Val) ->
    put({beat_v2_prep, Ref}, (prep_get(Ref))#{Key => Val}),
    ok.

fast_call({beat_v2_client, Ref, _, _, _} = C, Op, Args) ->
    %% Single-entry last-op cache first (=:= on the same args term
    %% beats hashing {Op, Args} into the prep map every call).
    Wire = case get({beat_v2_last_fast, Ref}) of
               {Op, CachedArgs, W} when CachedArgs =:= Args -> W;
               _ -> fast_call_cached(C, Ref, Op, Args)
           end,
    case Wire of
        {error, _} = E -> E;
        _ ->
            State = case Op of
                        get -> not_executed;
                        _ -> maybe_committed
                    end,
            case send_wire(C, Wire, State) of
                ok -> read_reply_fast(C);
                {error, _} = E2 -> E2
            end
    end.

fast_call_cached(C, Ref, Op, Args) ->
    CacheKey = {Op, Args},
    case maps:get(CacheKey, prep_get(Ref), undefined) of
        undefined ->
            case build_op(C, Op, Args, #{}, false) of
                {ok, W, _Cursor} ->
                    Prep = prep_get(Ref),
                    case map_size(Prep) >= 4096 of
                        true -> put({beat_v2_prep, Ref}, #{CacheKey => W});
                        false -> prep_put(Ref, CacheKey, W)
                    end,
                    put({beat_v2_last_fast, Ref}, {Op, Args, W}),
                    W;
                {error, _} = Err -> Err
            end;
        W ->
            put({beat_v2_last_fast, Ref}, {Op, Args, W}),
            W
    end.

%% Prepared pipeline/batch wire for a repeated Cmds term of hot ops.
prepared_wire({beat_v2_client, Ref, _, _, _} = C, Cmds, Kind) ->
    %% Single-entry last-wire cache first: hashing a 100-cmd list as a
    %% map key costs more than the send; =:= on the same term is O(1).
    case get({beat_v2_last_wire, Ref}) of
        {Kind, CachedCmds, Wire} when CachedCmds =:= Cmds -> {ok, Wire};
        _ -> prepared_wire_map(C, Cmds, Kind)
    end;
prepared_wire(_, _, _) -> none.

prepared_wire_map({beat_v2_client, Ref, _, _, _} = C, Cmds, Kind) ->
    CacheKey = {Kind, Cmds},
    case maps:get(CacheKey, prep_get(Ref), undefined) of
        undefined ->
            case hot_frames(C, Cmds, []) of
                {ok, Frames} ->
                    Wire = case Kind of
                               pipeline -> Frames;
                               batch ->
                                   Body = iolist_to_binary(Frames),
                                   encode_frame(opcode(batch), <<>>, Body)
                           end,
                    Prep = prep_get(Ref),
                    case map_size(Prep) >= 4096 of
                        true -> put({beat_v2_prep, Ref}, #{CacheKey => Wire});
                        false -> prep_put(Ref, CacheKey, Wire)
                    end,
                    put({beat_v2_last_wire, Ref}, {Kind, Cmds, Wire}),
                    {ok, Wire};
                none -> none
            end;
        Wire ->
            put({beat_v2_last_wire, Ref}, {Kind, Cmds, Wire}),
            {ok, Wire}
    end.

hot_frames(_C, [], Acc) -> {ok, lists:reverse(Acc)};
hot_frames(C, [Cmd | Rest], Acc) ->
    Parsed = case Cmd of
                 {get, K} -> {get, [K]};
                 {del, K} -> {del, [K]};
                 {incr, K} -> {incr, [K]};
                 {set, K, V} -> {set, [K, V]};
                 _ -> none
             end,
    case Parsed of
        none -> none;
        {Op, Args} ->
            case build_op(C, Op, Args, #{}, false) of
                {ok, W, _} -> hot_frames(C, Rest, [W | Acc]);
                {error, _} -> none
            end
    end.

%% Decode one fast reply from Buf; {ok, Val, Rest} | generic | incomplete.
decode_fast(<<Type:8, 0:8, _Hint:16/little, BodyLen:32/little,
              Body:BodyLen/binary, Rest/binary>>) when Type =< 4 ->
    Val = case {Type, Body} of
              {0, _} -> ok;
              {1, B} -> B;
              {2, <<V:64/little-signed>>} -> V;
              {2, _} -> protocol_error;
              {3, <<0>>} -> false;
              {3, <<1>>} -> true;
              {3, _} -> protocol_error;
              {4, _} -> undefined
          end,
    case Val of
        protocol_error -> {error, {protocol, fast_reply_body}};
        _ -> {ok, Val, Rest}
    end;
decode_fast(<<_Type:8, _Flags:8, _Hint:16/little, BodyLen:32/little,
              _Body:BodyLen/binary, _Rest/binary>>) ->
    generic;
decode_fast(<<_Type:8, Flags:8, _Hint:16/little, BodyLen:32/little,
              _/binary>>) when Flags band 16#E8 =/= 0; BodyLen > ?MAX_FRAME_BODY ->
    {error, {protocol, bad_reply_header}};
decode_fast(_) -> incomplete.

read_reply_fast(C) ->
    case read_replies_fast(C, 1, []) of
        {ok, [{error, {server, _, _, _, _, _, _} = E}]} -> {error, E};
        {ok, [V]} -> {ok, V};
        {error, _} = Err -> Err
    end.

read_replies_fast(_C, 0, Acc) -> {ok, lists:reverse(Acc)};
read_replies_fast({beat_v2_client, Ref, Mod, Sock, _} = C, N, Acc) ->
    case get({beat_v2, Ref}) of
        closed -> {error, closed};
        {Buf, Pushes, Subs, Hello} ->
            case decode_fast(Buf) of
                {ok, Val, Rest} ->
                    put({beat_v2, Ref}, {Rest, Pushes, Subs, Hello}),
                    read_replies_fast(C, N - 1, [Val | Acc]);
                {error, _} = Err ->
                    put({beat_v2, Ref}, closed),
                    _ = (catch Mod:close(Sock)),
                    Err;
                generic ->
                    case read_reply(C, false) of
                        {ok, V} -> read_replies_fast(C, N - 1, [V | Acc]);
                        {error, {server, _, _, _, _, _, _} = E} ->
                            read_replies_fast(C, N - 1, [{error, E} | Acc]);
                        {error, _} = Err -> Err
                    end;
                incomplete ->
                    case Mod:recv(Sock, 0, timeout_of(C)) of
                        {ok, Chunk} ->
                            put({beat_v2, Ref},
                                {<<Buf/binary, Chunk/binary>>,
                                 Pushes, Subs, Hello}),
                            read_replies_fast(C, N, Acc);
                        {error, timeout} ->
                            put({beat_v2, Ref}, closed),
                            {error, {timeout, maybe_committed}};
                        {error, Reason} ->
                            put({beat_v2, Ref}, closed),
                            {error, {io, Reason, maybe_committed}}
                    end
            end
    end.

%% BATCH_REPLY slots decoded from the buffer binary in place.
read_batch_fast({beat_v2_client, Ref, Mod, Sock, _} = C, Expected, Acc) ->
    case get({beat_v2, Ref}) of
        closed -> {error, closed};
        {Buf, Pushes, Subs, Hello} ->
            case Buf of
                <<16#08:8, _F:8, _H:16/little, BL:32/little,
                  _Body:BL/binary, _Rest/binary>> ->
                    case read_frame(C, timeout_of(C), maybe_committed, false) of
                        {ok, Frame} ->
                            stash_push(C, Frame),
                            read_batch_fast(C, Expected, Acc);
                        {error, _} = Err -> Err
                    end;
                <<16#09:8, Flags:8, _H:16/little, BL:32/little,
                  Body:BL/binary, Rest/binary>> when Flags band 16#02 =:= 0 ->
                    put({beat_v2, Ref}, {Rest, Pushes, Subs, Hello}),
                    SlotsBin = case Flags band 16#10 of
                                   0 -> Body;
                                   _ ->
                                       <<ExtLen:16/little, _/binary>> = Body,
                                       binary:part(Body, ExtLen,
                                                   byte_size(Body) - ExtLen)
                               end,
                    case decode_slots_fast(SlotsBin, []) of
                        {ok, Slots} ->
                            Acc2 = Acc ++ Slots,
                            case Flags band 16#04 of
                                0 ->
                                    case length(Acc2) =:= Expected of
                                        true -> {ok, Acc2};
                                        false -> {error, {protocol,
                                                          batch_slot_count}}
                                    end;
                                _ -> read_batch_fast(C, Expected, Acc2)
                            end;
                        {error, _} = Err -> Err
                    end;
                <<16#09:8, _F:8, _H:16/little, _BL:32/little,
                  _/binary>> ->
                    %% HAS_ID outer: generic path (buffer intact)
                    Built = [{<<>>, false, false} ||
                                _ <- lists:seq(1, Expected)],
                    case read_batch_reply(C, Built, []) of
                        {ok, Slots} -> {ok, Acc ++ Slots};
                        {error, _} = Err -> Err
                    end;
                <<Type:8, _F:8, _H:16/little, BL:32/little,
                  _Body:BL/binary, _Rest/binary>> ->
                    {error, {protocol, {expected_batch_reply, Type}}};
                _ ->
                    case Mod:recv(Sock, 0, timeout_of(C)) of
                        {ok, Chunk} ->
                            put({beat_v2, Ref},
                                {<<Buf/binary, Chunk/binary>>,
                                 Pushes, Subs, Hello}),
                            read_batch_fast(C, Expected, Acc);
                        {error, timeout} ->
                            put({beat_v2, Ref}, closed),
                            {error, {timeout, maybe_committed}};
                        {error, Reason} ->
                            put({beat_v2, Ref}, closed),
                            {error, {io, Reason, maybe_committed}}
                    end
            end
    end.

decode_slots_fast(<<>>, Acc) -> {ok, lists:reverse(Acc)};
decode_slots_fast(Bin, Acc) ->
    case decode_fast(Bin) of
        {ok, Val, Rest} -> decode_slots_fast(Rest, [Val | Acc]);
        {error, _} = Err -> Err;
        generic ->
            case parse_frame(Bin) of
                {ok, #{type := 16#09}, _} ->
                    {error, {protocol, nested_batch_reply}};
                {ok, Frame, Rest} ->
                    V = case decode_reply(Frame, false) of
                            {ok, Val} -> Val;
                            {error, E} -> {error, E}
                        end,
                    decode_slots_fast(Rest, [V | Acc]);
                _ -> {error, {protocol, batch_slot_truncated}}
            end;
        incomplete -> {error, {protocol, batch_slot_truncated}}
    end.

read_reply(C, Cursor) ->
    case read_frame(C, timeout_of(C), maybe_committed, false) of
        {ok, #{type := 16#08} = Frame} ->
            stash_push(C, Frame),
            read_reply(C, Cursor);
        {ok, Frame} ->
            case decode_reply(Frame, Cursor) of
                {ok, _} = R -> R;
                {error, {server, _, _, _, _, _, _} = E} -> {error, E};
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end.

stash_push({beat_v2_client, Ref, _, _, _}, Frame) ->
    case decode_reply(Frame) of
        {push, Push} ->
            {Buf, Pushes, Subs, Hello} = get({beat_v2, Ref}),
            put({beat_v2, Ref}, {Buf, Pushes ++ [Push], Subs, Hello});
        _ -> ok
    end.

timeout_of({beat_v2_client, _, _, _, Opts}) ->
    maps:get(timeout, Opts, ?DEFAULT_TIMEOUT).

send_wire({beat_v2_client, Ref, Mod, Sock, _}, Wire, State) ->
    case get({beat_v2, Ref}) of
        closed -> {error, closed};
        _ ->
            case Mod:send(Sock, Wire) of
                ok -> ok;
                {error, Reason} ->
                    put({beat_v2, Ref}, closed),
                    {error, {io, Reason, State}}
            end
    end.

read_frame({beat_v2_client, Ref, Mod, Sock, _} = C, Timeout, State, HelloPhase) ->
    case get({beat_v2, Ref}) of
        undefined -> {error, {invalid, not_attached}};
        closed -> {error, closed};
        {Buf, Pushes, Subs, Hello} ->
            MaxBody = case Hello of
                          undefined -> ?MAX_FRAME_BODY;
                          _ -> maps:get(max_frame_body, Hello)
                      end,
            case parse_frame(Buf, MaxBody) of
                {ok, Frame, Rest} ->
                    put({beat_v2, Ref}, {Rest, Pushes, Subs, Hello}),
                    {ok, Frame};
                {error, _} = Err ->
                    put({beat_v2, Ref}, closed),
                    _ = (catch Mod:close(Sock)),
                    Err;
                incomplete ->
                    case HelloPhase andalso Buf =/= <<>> andalso
                         binary:first(Buf) =:= $- of
                        true -> {error, {protocol, v1_server_no_v2}};
                        false ->
                            case Mod:recv(Sock, 0, Timeout) of
                                {ok, Chunk} ->
                                    put({beat_v2, Ref},
                                        {<<Buf/binary, Chunk/binary>>,
                                         Pushes, Subs, Hello}),
                                    read_frame(C, Timeout, State, HelloPhase);
                                {error, timeout} ->
                                    put({beat_v2, Ref}, closed),
                                    {error, {timeout, State}};
                                {error, Reason} ->
                                    put({beat_v2, Ref}, closed),
                                    {error, {io, Reason, State}}
                            end
                    end
            end
    end.

%%%===================================================================
%%% Op encoding + validation
%%%===================================================================

build_op(C, Op, Args, Opts, InBatch) ->
    case InBatch andalso lists:member(Op, [hello, quit, subscribe,
                                           psubscribe, unsubscribe, batch]) of
        true -> {error, {invalid, {illegal_in_batch, Op}}};
        false ->
            case validate_opts(C, Op, Opts) of
                ok ->
                    case encode_args(C, Op, Args) of
                        {ok, Key, ArgBytes, Cursor} ->
                            {ok, encode_frame(opcode(Op), Key, ArgBytes,
                                              maps:get(quiet, Opts, false),
                                              ext_block(Opts)), Cursor};
                        {error, _} = Err -> Err
                    end;
                {error, _} = Err -> Err
            end
    end.

validate_opts(C, Op, Opts) ->
    Hello = hello(C),
    Checks =
        [fun() ->
                 case maps:get(quiet, Opts, false) of
                     false -> ok;
                     true ->
                         case lists:member(Op, write_ops()) orelse Op =:= publish of
                             false -> {error, {invalid, {quiet_illegal, Op}}};
                             true -> feature_check(Hello, quiet)
                         end
                 end
         end,
         fun() ->
                 case maps:get(durability, Opts, undefined) of
                     undefined -> ok;
                     D when D >= 0, D =< 3 ->
                         case feature_check(Hello, durability_levels) of
                             ok ->
                                 case Hello =/= undefined andalso
                                      D > maps:get(max_durability, Hello) of
                                     true -> {error, {invalid, durability_above_max}};
                                     false -> ok
                                 end;
                             Err -> Err
                         end;
                     _ -> {error, {invalid, durability}}
                 end
         end,
         fun() ->
                 case maps:get(deadline_ms, Opts, undefined) of
                     undefined -> ok;
                     Ms when Ms >= 0, Ms =< 600000 ->
                         feature_check(Hello, deadline);
                     _ -> {error, {invalid, deadline_ms}}
                 end
         end,
         fun() ->
                 case maps:get(idempotency_key, Opts, undefined) of
                     undefined -> ok;
                     K when byte_size(K) =:= 16 ->
                         case lists:member(Op, idempotent_ops()) of
                             false -> {error, {invalid, {idempotency_illegal, Op}}};
                             true -> feature_check(Hello, idempotency)
                         end;
                     _ -> {error, {invalid, idempotency_key}}
                 end
         end,
         fun() ->
                 case lists:member(Op, [hset, hget, hdel, hgetall, hlen, hincrby]) of
                     true -> feature_check(Hello, hash_ops);
                     false -> ok
                 end
         end,
         fun() ->
                 case lists:member(Op, [mget, mset]) of
                     true -> feature_check(Hello, mget_mset);
                     false -> ok
                 end
         end],
    run_checks(Checks).

run_checks([]) -> ok;
run_checks([F | Rest]) ->
    case F() of
        ok -> run_checks(Rest);
        {error, _} = Err -> Err
    end.

feature_check(undefined, _) -> ok;
feature_check(Hello, Name) ->
    case maps:get(features, Hello) band feature_bit(Name) of
        0 -> {error, {feature, Name}};
        _ -> ok
    end.

check_key(C, Key) ->
    K = to_bin(Key),
    Max = case hello(C) of
              undefined -> ?MAX_KEY;
              H -> maps:get(max_key, H)
          end,
    if K =:= <<>> -> {error, {invalid, empty_key}};
       byte_size(K) > Max -> {error, {invalid, key_too_long}};
       true -> {ok, K}
    end.

check_value(C, Val) ->
    V = to_bin(Val),
    Max = case hello(C) of
              undefined -> ?MAX_VALUE;
              H -> maps:get(max_value_to_server, H)
          end,
    case byte_size(V) > Max of
        true -> {error, {invalid, value_too_large}};
        false -> {ok, V}
    end.

member_bin(M) ->
    B = to_bin(M),
    case byte_size(B) > 65535 of
        true -> {error, {invalid, member_too_long}};
        false -> {ok, <<(byte_size(B)):16/little, B/binary>>}
    end.

ttl_bin(T) when T >= 1, T =< 2147483647 -> {ok, <<T:64/little-signed>>};
ttl_bin(_) -> {error, {invalid, ttl_ms}}.

i64_bin(N) when N >= -9223372036854775808, N < 9223372036854775808 ->
    {ok, <<N:64/little-signed>>};
i64_bin(_) -> {error, {invalid, i64_range}}.

encode_args(_C, ping, [undefined]) -> {ok, <<>>, <<>>, false};
encode_args(_C, ping, [Payload]) -> {ok, <<>>, to_bin(Payload), false};
encode_args(C, Op, [K]) when Op =:= get; Op =:= del; Op =:= incr;
                             Op =:= card; Op =:= ttl; Op =:= hgetall;
                             Op =:= hlen ->
    case check_key(C, K) of
        {ok, KB} -> {ok, KB, <<>>, false};
        Err -> Err
    end;
encode_args(C, set, [K, V]) ->
    with([fun() -> check_key(C, K) end, fun() -> check_value(C, V) end],
         fun([KB, VB]) -> {ok, KB, VB, false} end);
encode_args(C, Op, [K, D]) when Op =:= incrby; Op =:= decrby; Op =:= setctr ->
    with([fun() -> check_key(C, K) end, fun() -> i64_bin(D) end],
         fun([KB, DB]) -> {ok, KB, DB, false} end);
encode_args(C, Op, [K, M]) when Op =:= addset; Op =:= delset;
                                Op =:= hasset; Op =:= hget; Op =:= hdel ->
    with([fun() -> check_key(C, K) end, fun() -> member_bin(M) end],
         fun([KB, MB]) -> {ok, KB, MB, false} end);
encode_args(C, Op, [K, Cursor, Count]) when Op =:= members; Op =:= scan ->
    case Count >= 1 andalso Count =< 10000 of
        false -> {error, {invalid, count}};
        true ->
            case check_key(C, K) of
                {ok, KB} ->
                    {ok, KB, <<Cursor:64/little, Count:32/little>>, true};
                Err -> Err
            end
    end;
encode_args(C, expire, [K, Ttl]) ->
    with([fun() -> check_key(C, K) end, fun() -> ttl_bin(Ttl) end],
         fun([KB, TB]) -> {ok, KB, TB, false} end);
encode_args(C, setex, [K, Ttl, V]) ->
    with([fun() -> check_key(C, K) end, fun() -> ttl_bin(Ttl) end,
          fun() -> check_value(C, V) end],
         fun([KB, TB, VB]) -> {ok, KB, <<TB/binary, VB/binary>>, false} end);
encode_args(C, addsetex, [K, Ttl, M]) ->
    with([fun() -> check_key(C, K) end, fun() -> ttl_bin(Ttl) end,
          fun() -> member_bin(M) end],
         fun([KB, TB, MB]) -> {ok, KB, <<TB/binary, MB/binary>>, false} end);
encode_args(C, publish, [Ch, Msg]) ->
    M = to_bin(Msg),
    Cap = case hello(C) of
              undefined -> 262144;
              H -> maps:get(max_push_payload, H)
          end,
    case byte_size(M) > Cap of
        true -> {error, {invalid, push_payload_too_large}};
        false ->
            case check_key(C, Ch) of
                {ok, KB} -> {ok, KB, M, false};
                Err -> Err
            end
    end;
encode_args(C, Op, [Ch]) when Op =:= subscribe; Op =:= psubscribe ->
    case check_key(C, Ch) of
        {ok, KB} -> {ok, KB, <<>>, false};
        Err -> Err
    end;
encode_args(_C, unsubscribe, [undefined]) -> {ok, <<>>, <<>>, false};
encode_args(C, unsubscribe, [Ch]) ->
    case check_key(C, Ch) of
        {ok, KB} -> {ok, KB, <<>>, false};
        Err -> Err
    end;
encode_args(_C, channels, [undefined]) -> {ok, <<>>, <<>>, false};
encode_args(C, channels, [Pattern]) ->
    case check_key(C, Pattern) of
        {ok, KB} -> {ok, KB, <<>>, false};
        Err -> Err
    end;
encode_args(_C, Op, []) when Op =:= stats; Op =:= quit ->
    {ok, <<>>, <<>>, false};
encode_args(_C, auth, [Token]) ->
    T = to_bin(Token),
    case byte_size(T) > 4096 of
        true -> {error, {invalid, auth_token_too_long}};
        false -> {ok, <<>>, T, false}
    end;
encode_args(_C, cancel, [TargetId]) ->
    {ok, <<>>, <<TargetId:32/little>>, false};
encode_args(C, hset, [K, F, V]) ->
    with([fun() -> check_key(C, K) end, fun() -> member_bin(F) end,
          fun() -> check_value(C, V) end],
         fun([KB, FB, VB]) -> {ok, KB, <<FB/binary, VB/binary>>, false} end);
encode_args(C, hincrby, [K, F, D]) ->
    with([fun() -> check_key(C, K) end, fun() -> member_bin(F) end,
          fun() -> i64_bin(D) end],
         fun([KB, FB, DB]) -> {ok, KB, <<FB/binary, DB/binary>>, false} end);
encode_args(C, mget, [Keys]) ->
    case length(Keys) >= 1 andalso length(Keys) =< 10000 of
        false -> {error, {invalid, mget_count}};
        true ->
            case check_keys(C, Keys, []) of
                {ok, KBs} ->
                    Body = iolist_to_binary(
                             [<<(length(KBs)):32/little>> |
                              [<<(byte_size(K)):16/little, K/binary>> || K <- KBs]]),
                    {ok, <<>>, Body, false};
                Err -> Err
            end
    end;
encode_args(C, mset, [Pairs0]) ->
    Pairs = case is_map(Pairs0) of
                true -> maps:to_list(Pairs0);
                false -> Pairs0
            end,
    case length(Pairs) >= 1 andalso length(Pairs) =< 10000 of
        false -> {error, {invalid, mset_count}};
        true ->
            case check_pairs(C, Pairs, []) of
                {ok, Enc} ->
                    Body = iolist_to_binary(
                             [<<(length(Pairs)):32/little>> | Enc]),
                    {ok, <<>>, Body, false};
                Err -> Err
            end
    end;
encode_args(_, Op, _) -> {error, {invalid, {unknown_op, Op}}}.

with(Funs, Done) -> with(Funs, Done, []).
with([], Done, Acc) -> Done(lists:reverse(Acc));
with([F | Rest], Done, Acc) ->
    case F() of
        {ok, V} -> with(Rest, Done, [V | Acc]);
        {error, _} = Err -> Err
    end.

check_keys(_, [], Acc) -> {ok, lists:reverse(Acc)};
check_keys(C, [K | Rest], Acc) ->
    case check_key(C, K) of
        {ok, KB} -> check_keys(C, Rest, [KB | Acc]);
        Err -> Err
    end.

check_pairs(_, [], Acc) -> {ok, lists:reverse(Acc)};
check_pairs(C, [{K, V} | Rest], Acc) ->
    case {check_key(C, K), check_value(C, V)} of
        {{ok, KB}, {ok, VB}} ->
            Enc = <<(byte_size(KB)):16/little, KB/binary,
                    (byte_size(VB)):32/little, VB/binary>>,
            check_pairs(C, Rest, [Enc | Acc]);
        {{error, _} = Err, _} -> Err;
        {_, {error, _} = Err} -> Err
    end.

%%%===================================================================
%%% v1 fallback adapter (common ops only)
%%%===================================================================

v1_call(V1, ping, _) ->
    case beat:ping(V1) of ok -> {ok, ok}; Other -> Other end;
v1_call(V1, get, [K]) -> beat:get(V1, K);
v1_call(V1, set, [K, V]) ->
    case beat:set(V1, K, V) of ok -> {ok, ok}; Other -> Other end;
v1_call(V1, del, [K]) ->
    case beat:del(V1, K) of
        {ok, true} -> {ok, 1};
        {ok, false} -> {ok, 0};
        Other -> Other
    end;
v1_call(V1, incr, [K]) -> beat:incr(V1, K);
v1_call(V1, incrby, [K, D]) -> beat:incrby(V1, K, D);
v1_call(V1, addset, [K, M]) ->
    case beat:addset(V1, K, M) of ok -> {ok, 1}; Other -> Other end;
v1_call(V1, hasset, [K, M]) -> beat:hasset(V1, K, M);
v1_call(V1, card, [K]) -> beat:card(V1, K);
v1_call(V1, members, [K, _, _]) ->
    case beat:members(V1, K) of
        {ok, Ms} -> {ok, {0, Ms}};
        Other -> Other
    end;
v1_call(V1, publish, [Ch, Msg]) -> beat:publish(V1, Ch, Msg);
v1_call(_, Op, _) -> {error, {invalid, {v1_fallback_unsupported, Op}}}.

%%%===================================================================
%%% Helpers (TLS parity with v1 beat module)
%%%===================================================================

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> iolist_to_binary(L);
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8).

normalize(Opts) when is_map(Opts) -> Opts;
normalize(Opts) when is_list(Opts) -> maps:from_list(Opts).

host_string(H) when is_binary(H) -> binary_to_list(H);
host_string(H) -> H.

ensure_ssl() ->
    case application:ensure_all_started(ssl) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok;
        {error, Reason} -> error({tls, Reason})
    end.

build_ssl_opts(Host, T) ->
    Base = [{versions, ['tlsv1.2', 'tlsv1.3']}],
    Verify = case maps:get(insecure_skip_verify, T, false) of
                 true -> [{verify, verify_none}];
                 false ->
                     CA = case maps:get(cacertfile, T, undefined) of
                              undefined ->
                                  [{cacerts, public_key:cacerts_get()}];
                              File -> [{cacertfile, File}]
                          end,
                     SNI = host_string(maps:get(server_name, T, Host)),
                     [{verify, verify_peer},
                      {server_name_indication, SNI},
                      {customize_hostname_check,
                       [{match_fun, public_key:pkix_verify_hostname_match_fun(https)}]} | CA]
             end,
    Cert = case maps:get(certfile, T, undefined) of
               undefined -> [];
               CF -> [{certfile, CF}]
           end,
    Key = case maps:get(keyfile, T, undefined) of
              undefined -> [];
              KF -> [{keyfile, KF}]
          end,
    Base ++ Verify ++ Cert ++ Key ++ maps:get(ssl_options, T, []).

controlling_process({beat_v2_client, _, gen_tcp, Sock, _}, Pid) ->
    gen_tcp:controlling_process(Sock, Pid);
controlling_process({beat_v2_client, _, ssl, Sock, _}, Pid) ->
    ssl:controlling_process(Sock, Pid);
controlling_process({beat_v1_fallback, V1, _}, Pid) ->
    beat:controlling_process(V1, Pid).
