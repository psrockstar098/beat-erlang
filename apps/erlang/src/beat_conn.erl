%% @doc One actor per TCP connection. A gen_server owning one
%% socket (plain gen_tcp or ssl, via the Transport parameter).
%% Starts in v1 line-packet framing; HELLO 2 switches the
%% socket to {packet, 4} binary framing (docs/protocol.md):
%% the driver strips/adds the u32be length header, payloads
%% are argc + length-prefixed args, replies are typed frames.
%% MEMBERS/HGETALL/CHANNELS are *-framed replies and pub/sub
%% deliveries arrive asynchronously ("! channel msg" lines in
%% v1, '!' frames in v2) interleaved with replies.
%%
%% CRASH kills exactly this process (exit/1): the socket closes
%% with it, the simple_one_for_one supervisor does NOT restart it
%% (temporary child), and every other connection is unaffected.
%%
%% Socket flow control: {active, 64} — the driver delivers up to
%% 64 lines, then sends {tcp_passive, Socket} and we re-arm.
%% {active, once} cost a setopts round-trip per request; active
%% true would let a pipelining client flood the mailbox without
%% bound. 64 is the bounded middle.
%%
%% Idle connections hibernate after 5s (gen_server timeout ->
%% hibernate): heap shrinks to minimum, which is what makes tens
%% of thousands of mostly idle connection processes affordable.
%% Hibernating on EVERY request (the old behaviour) paid a full
%% GC + heap shrink/grow cycle per command under load, and 50k
%% full GCs during a connect burst.
%%
%% TLS: the acceptor hands over the raw transport socket; the
%% ssl handshake happens HERE with a 5s timeout, so stalled or
%% slow-loris clients block only their own actor, never an
%% acceptor (16 stalled handshakes used to deadlock the TLS
%% listener).
-module(beat_conn).
-behaviour(gen_server).

-export([start_link/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(ACTIVE_N, 64).
-define(HIBERNATE_AFTER_MS, 5000).
%% Orphan guard: if the acceptor dies between start_child and the
%% `go` cast, this process would wait forever holding a socket.
-define(GO_TIMEOUT_MS, 10000).
-define(TLS_HANDSHAKE_TIMEOUT_MS, 5000).

-record(state, {socket :: port() | ssl:sslsocket(),
                transport :: gen_tcp | ssl,
                %% set only until the TLS handshake completes
                ssl_opts :: list() | undefined,
                started = false :: boolean(),
                %% pub/sub channels/patterns this connection
                %% subscribed to (registry/monitor cleanup lives
                %% in beat_pubsub)
                subs = #{} :: #{binary() => true},
                psubs = #{} :: #{binary() => true},
                %% HELLO 2 negotiated: {packet, 4} framing
                v2 = false :: boolean()}).

%% Transport: gen_tcp | {ssl, SslOpts} (handshake pending).
start_link(Socket, Transport) ->
    gen_server:start_link(?MODULE, {Socket, Transport}, []).

init({Socket, gen_tcp}) ->
    {ok, #state{socket = Socket, transport = gen_tcp}, ?GO_TIMEOUT_MS};
init({Socket, {ssl, SslOpts}}) ->
    {ok, #state{socket = Socket, transport = ssl, ssl_opts = SslOpts},
     ?GO_TIMEOUT_MS}.

handle_call(_Req, _From, S) -> {reply, ok, S, ?HIBERNATE_AFTER_MS}.

%% The acceptor hands the socket over, then casts `go`: only then
%% do we touch the socket (avoids the controlling-process race).
handle_cast(go, #state{ssl_opts = SslOpts, socket = Socket} = S)
  when SslOpts =/= undefined ->
    case ssl:handshake(Socket, SslOpts, ?TLS_HANDSHAKE_TIMEOUT_MS) of
        {ok, SslSocket} ->
            activate(S#state{socket = SslSocket, ssl_opts = undefined});
        {error, _Reason} ->
            {stop, normal, S}
    end;
handle_cast(go, S) ->
    activate(S);
handle_cast(_Msg, S) -> {noreply, S, ?HIBERNATE_AFTER_MS}.

activate(#state{socket = Socket, transport = Transport} = S) ->
    case setopts(Transport, Socket, [{active, ?ACTIVE_N}]) of
        ok -> {noreply, S#state{started = true}, ?HIBERNATE_AFTER_MS};
        {error, _} -> {stop, normal, S}
    end.

handle_info({tcp, Socket, Data}, #state{socket = Socket, v2 = true} = S) ->
    handle_frame(Data, S);
handle_info({ssl, Socket, Data}, #state{socket = Socket, v2 = true} = S) ->
    handle_frame(Data, S);
handle_info({tcp, Socket, Data}, #state{socket = Socket} = S) ->
    handle_line(Data, S);
handle_info({ssl, Socket, Data}, #state{socket = Socket} = S) ->
    handle_line(Data, S);
handle_info({tcp_passive, Socket}, #state{socket = Socket} = S) ->
    rearm(S);
handle_info({ssl_passive, Socket}, #state{socket = Socket} = S) ->
    rearm(S);
handle_info(timeout, #state{started = false} = S) ->
    %% `go` never arrived: acceptor died mid-handoff. Don't leak.
    {stop, normal, S};
handle_info(timeout, S) ->
    {noreply, S, hibernate};
handle_info({beat_pubsub, Channel, Msg},
            #state{socket = Socket, transport = Transport} = S) ->
    %% Async delivery; only for channels/patterns this
    %% connection holds (the registry only sends to
    %% subscribers, this is belt and braces against a stale
    %% in-flight message). A v1 connection skips messages it
    %% cannot represent (binary/empty/>4096; spec).
    Held = maps:is_key(Channel, S#state.subs) orelse
        lists:any(fun(P) -> beat_pubsub:glob_match(P, Channel) end,
                  maps:keys(S#state.psubs)),
    case Held of
        false ->
            {noreply, S, ?HIBERNATE_AFTER_MS};
        true when S#state.v2 ->
            Frame = [<<"!">>, <<(byte_size(Channel)):32/big>>, Channel,
                     <<(byte_size(Msg)):32/big>>, Msg],
            send_raw(Transport, Socket, Frame, S);
        true ->
            case beat_kv:v1_representable(Msg) of
                true ->
                    send_reply(Transport, Socket,
                               [<<"! ">>, Channel, <<" ">>, Msg], S);
                false ->
                    {noreply, S, ?HIBERNATE_AFTER_MS}
            end
    end;
handle_info({tcp_closed, Socket}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({ssl_closed, Socket}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({tcp_error, Socket, _Reason}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({ssl_error, Socket, _Reason}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info(_Info, S) -> {noreply, S, ?HIBERNATE_AFTER_MS}.

rearm(#state{socket = Socket, transport = Transport} = S) ->
    case setopts(Transport, Socket, [{active, ?ACTIVE_N}]) of
        ok -> {noreply, S, ?HIBERNATE_AFTER_MS};
        {error, _} -> {stop, normal, S}
    end.

terminate(_Reason, #state{socket = Socket, transport = Transport}) ->
    %% ssl:close is correct both pre- and post-handshake
    %% (transport_accept already returns an sslsocket).
    catch Transport:close(Socket),
    ok.

%% ------------------------------------------------------------------
%% Protocol
%% ------------------------------------------------------------------

handle_line(Data, #state{socket = Socket, transport = Transport} = S) ->
    %% Line-length cap: 8192 bytes excluding the terminator
    %% ("-ERR line too long" + close), docs/protocol.md. The inet
    %% driver does not enforce packet_size for line packets;
    %% instead it delivers an over-buffer line in chunks, and a
    %% chunk not ending in \n is exactly that case (the socket
    %% buffer is 16384, so any legal line arrives whole). A
    %% client streaming without a newline gets cut off instead of
    %% growing a buffer without bound.
    ContentLen = case byte_size(Data) >= 2 andalso
                      binary:part(Data, byte_size(Data) - 2, 2) of
                     <<"\r\n">> -> byte_size(Data) - 2;
                     _ -> max(0, byte_size(Data) - 1)
                 end,
    case Data =/= <<>> andalso binary:last(Data) =:= $\n
         andalso ContentLen =< 8192 of
        true ->
            Line = strip_line(Data),
            dispatch(parse(Line), S);
        false ->
            _ = Transport:send(Socket, <<"-ERR line too long\n">>),
            {stop, normal, S}
    end.

%% v2 frame payload: u8 argc + argc x (u32be len + bytes).
%% Oversize payloads are rejected before parsing (the driver
%% packet_size cap is looser so this error frame can still be
%% sent for frames up to 2 MiB; past that the driver closes).
-define(MAX_FRAME_PAYLOAD, 1052672).

handle_frame(Payload, #state{socket = Socket, transport = Transport} = S) ->
    case byte_size(Payload) > ?MAX_FRAME_PAYLOAD of
        true ->
            _ = Transport:send(Socket, frame_error(<<"ERR frame too large">>)),
            {stop, normal, S};
        false ->
            case parse_frame(Payload) of
                {ok, Tokens} ->
                    dispatch(parse_tokens(Tokens, true), S);
                error ->
                    _ = Transport:send(
                          Socket, frame_error(<<"ERR malformed frame">>)),
                    {stop, normal, S}
            end
    end.

parse_frame(<<Argc, Rest/binary>>) when Argc >= 1, Argc =< 8 ->
    parse_frame_args(Rest, Argc, []);
parse_frame(_Payload) ->
    error.

parse_frame_args(<<>>, 0, Acc) ->
    {ok, lists:reverse(Acc)};
parse_frame_args(<<Len:32/big, Rest/binary>>, N, Acc) when N > 0 ->
    case Rest of
        <<Arg:Len/binary, Tail/binary>> ->
            parse_frame_args(Tail, N - 1, [Arg | Acc]);
        _ -> error
    end;
parse_frame_args(_Rest, _N, _Acc) ->
    error.

frame_error(Msg) ->
    [<<"-">>, Msg].

%% Typed dispatch result -> wire, v1 line or v2 frame.
%% {status, Bin} | {int, N} | {bulk, Bin | nil} |
%% {array, [Bin]} | {error, Msg} | {subscribe, Ch} |
%% {psubscribe, P} | {unsubscribe, Ch} | {punsubscribe, P} |
%% {hello, Version | none} | {quit} | {crash}
dispatch({quit}, #state{socket = Socket, transport = Transport} = S) ->
    catch Transport:close(Socket),
    {stop, normal, S};
dispatch({crash}, _S) ->
    %% Deliberate abnormal exit: supervisor (temporary
    %% child) will not restart us; other actors unaffected.
    exit(connection_crash_requested);
dispatch({hello, Version},
         #state{socket = Socket, transport = Transport} = S) ->
    case Version of
        none -> send_reply(Transport, Socket, <<"+HELLO 1">>, S);
        <<"1">> -> send_reply(Transport, Socket, <<"+HELLO 1">>, S);
        <<"2">> when not S#state.v2 ->
            %% Reply in v1 framing, then switch the socket to
            %% {packet, 4}: every later byte is framed (spec).
            case Transport:send(Socket, <<"+HELLO 2\n">>) of
                ok ->
                    Opts = [{packet, 4},
                            {packet_size, 2097152},
                            {active, ?ACTIVE_N}],
                    case setopts(Transport, Socket, Opts) of
                        ok -> {noreply, S#state{v2 = true},
                               ?HIBERNATE_AFTER_MS};
                        {error, _} -> {stop, normal, S}
                    end;
                {error, _} -> {stop, normal, S}
            end;
        _ ->
            send_typed({error, <<"unsupported protocol version">>}, S)
    end;
dispatch({subscribe, Channel}, S) ->
    {ok, Count} = beat_pubsub:subscribe(Channel, self()),
    Subs = maps:put(Channel, true, S#state.subs),
    send_typed({status, <<"OK ", (integer_to_binary(Count))/binary>>},
               S#state{subs = Subs});
dispatch({psubscribe, Pattern}, S) ->
    {ok, Count} = beat_pubsub:subscribe_pattern(Pattern, self()),
    Psubs = maps:put(Pattern, true, S#state.psubs),
    send_typed({status, <<"OK ", (integer_to_binary(Count))/binary>>},
               S#state{psubs = Psubs});
dispatch({unsubscribe, Channel}, S) ->
    {ok, Count} = beat_pubsub:unsubscribe(Channel, self()),
    Subs = maps:remove(Channel, S#state.subs),
    send_typed({status, <<"OK ", (integer_to_binary(Count))/binary>>},
               S#state{subs = Subs});
dispatch({punsubscribe, Pattern}, S) ->
    {ok, Count} = beat_pubsub:unsubscribe_pattern(Pattern, self()),
    Psubs = maps:remove(Pattern, S#state.psubs),
    send_typed({status, <<"OK ", (integer_to_binary(Count))/binary>>},
               S#state{psubs = Psubs});
dispatch(Typed, S) ->
    send_typed(Typed, S).

send_typed(Typed, #state{socket = Socket, transport = Transport,
                         v2 = true} = S) ->
    send_raw(Transport, Socket, render_v2(Typed), S);
send_typed(Typed, #state{socket = Socket, transport = Transport} = S) ->
    send_reply(Transport, Socket, render_v1(Typed), S).

render_v1({status, Bin}) -> [<<"+">>, Bin];
render_v1({int, N}) -> [<<":">>, integer_to_binary(N)];
render_v1({bulk, nil}) -> <<"$-1">>;
render_v1({bulk, Bin}) -> [<<"$">>, Bin];
render_v1({array, Items}) ->
    [<<"*">>, integer_to_binary(length(Items)) |
     [[<<"\n$">>, Item] || Item <- Items]];
render_v1({error, Msg}) -> [<<"-ERR ">>, Msg].

render_v2({status, Bin}) -> [<<"+">>, Bin];
render_v2({int, N}) -> [<<":">>, <<N:64/big-signed>>];
render_v2({bulk, nil}) -> [<<"$">>, <<16#FFFFFFFF:32/big>>];
render_v2({bulk, Bin}) ->
    [<<"$">>, <<(byte_size(Bin)):32/big>>, Bin];
render_v2({array, Items}) ->
    [<<"*">>, <<(length(Items)):32/big>> |
     [[<<(byte_size(Item)):32/big>>, Item] || Item <- Items]];
render_v2({error, Msg}) -> [<<"-ERR ">>, Msg].

%% A dropped client mid-reply is normal, not a crash: stop quietly
%% instead of badmatch-crashing into the logger (at 50k conns the
%% crash reports alone become the load).
send_reply(Transport, Socket, Reply, S) ->
    case Transport:send(Socket, [Reply, <<"\n">>]) of
        ok -> {noreply, S, ?HIBERNATE_AFTER_MS};
        {error, _} -> {stop, normal, S}
    end.

%% v2: the driver adds the u32be length header; no newline.
send_raw(Transport, Socket, Frame, S) ->
    case Transport:send(Socket, Frame) of
        ok -> {noreply, S, ?HIBERNATE_AFTER_MS};
        {error, _} -> {stop, normal, S}
    end.

%% {packet, line} delivers the line WITH its terminator.
strip_line(Data) ->
    NoNl = case binary:split(Data, <<"\n">>) of
               [Line, _Rest] -> Line;
               [Line] -> Line
           end,
    case NoNl of
        <<>> -> <<>>;
        _ ->
            case binary:at(NoNl, byte_size(NoNl) - 1) of
                $\r -> binary:part(NoNl, 0, byte_size(NoNl) - 1);
                _ -> NoNl
            end
    end.

%% Fast path: exact command prefix + single-space-separated args
%% (what every real client sends). Anything with odd spacing
%% falls through to the tokenising parse, so accepted syntax and
%% error messages are byte-identical to the slow path. V1 only;
%% v2 frames go straight to parse_tokens/2 with V2=true.
parse(<<"PING">>) -> {status, <<"PONG">>};
parse(<<"CRASH">>) -> {crash};
parse(<<"QUIT">>) -> {quit};
parse(<<"HELLO">>) -> {hello, none};
parse(<<"SET ", Rest/binary>>) -> fast2(Rest, fun(K, V) -> do_set(K, V, false) end, <<"SET">>);
parse(<<"ADDSET ", Rest/binary>>) -> fast2(Rest, fun do_addset/2, <<"ADDSET">>);
parse(<<"HASSET ", Rest/binary>>) -> fast2(Rest, fun do_hasset/2, <<"HASSET">>);
parse(<<"DELSET ", Rest/binary>>) -> fast2(Rest, fun do_delset/2, <<"DELSET">>);
parse(<<"EXPIRE ", Rest/binary>>) -> fast2(Rest, fun do_expire/2, <<"EXPIRE">>);
parse(<<"INCRBY ", Rest/binary>>) -> fast2(Rest, fun do_incrby/2, <<"INCRBY">>);
parse(<<"PUBLISH ", Rest/binary>>) -> fast2(Rest, fun(C, M) -> do_publish(C, M, false) end, <<"PUBLISH">>);
parse(<<"HSET ", Rest/binary>>) -> fast3(Rest, fun(K, F, V) -> do_hset(K, F, V, false) end, <<"HSET">>);
parse(<<"HGET ", Rest/binary>>) -> fast2(Rest, fun(K, F) -> do_hget(K, F, false) end, <<"HGET">>);
parse(<<"HDEL ", Rest/binary>>) -> fast2(Rest, fun do_hdel/2, <<"HDEL">>);
parse(<<"HINCRBY ", Rest/binary>>) -> fast3(Rest, fun do_hincrby/3, <<"HINCRBY">>);
parse(<<"GET ", Rest/binary>>) -> fast1(Rest, fun(K) -> do_get(K, false) end, <<"GET">>);
parse(<<"DEL ", Rest/binary>>) -> fast1(Rest, fun do_del/1, <<"DEL">>);
parse(<<"INCR ", Rest/binary>>) -> fast1(Rest, fun do_incr/1, <<"INCR">>);
parse(<<"TTL ", Rest/binary>>) -> fast1(Rest, fun do_ttl/1, <<"TTL">>);
parse(<<"CARD ", Rest/binary>>) -> fast1(Rest, fun do_card/1, <<"CARD">>);
parse(<<"MEMBERS ", Rest/binary>>) -> fast1(Rest, fun do_members/1, <<"MEMBERS">>);
parse(<<"HGETALL ", Rest/binary>>) -> fast1(Rest, fun(K) -> do_hgetall(K, false) end, <<"HGETALL">>);
parse(<<"HLEN ", Rest/binary>>) -> fast1(Rest, fun do_hlen/1, <<"HLEN">>);
parse(<<"SUBSCRIBE ", Rest/binary>>) ->
    fast1(Rest, fun do_subscribe/1, <<"SUBSCRIBE">>);
parse(<<"PSUBSCRIBE ", Rest/binary>>) ->
    fast1(Rest, fun do_psubscribe/1, <<"PSUBSCRIBE">>);
parse(<<"UNSUBSCRIBE ", Rest/binary>>) ->
    fast1(Rest, fun do_unsubscribe/1, <<"UNSUBSCRIBE">>);
parse(<<"PUNSUBSCRIBE ", Rest/binary>>) ->
    fast1(Rest, fun do_punsubscribe/1, <<"PUNSUBSCRIBE">>);
parse(<<"CHANNELS">>) -> do_channels(none);
parse(<<"CHANNELS ", Rest/binary>>) ->
    fast1(Rest, fun do_channels/1, <<"CHANNELS">>);
parse(<<"HELLO ", Rest/binary>>) ->
    fast1(Rest, fun(V) -> {hello, V} end, <<"HELLO">>);
parse(<<"DECR ", Rest/binary>>) -> parse_tokens_line(<<"DECR ", Rest/binary>>);
parse(<<"DECR">>) -> parse_tokens_line(<<"DECR">>);
parse(Line) -> parse_tokens_line(Line).

fast1(Rest, Fun, Cmd) ->
    case binary:match(Rest, <<" ">>) of
        nomatch when Rest =/= <<>> -> Fun(Rest);
        _ -> parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
    end.

fast2(Rest, Fun, Cmd) ->
    case binary:split(Rest, <<" ">>) of
        [A, B] when A =/= <<>>, B =/= <<>> ->
            case binary:match(B, <<" ">>) of
                nomatch -> Fun(A, B);
                _ -> parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
            end;
        _ ->
            parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
    end.

fast3(Rest, Fun, Cmd) ->
    case binary:split(Rest, <<" ">>) of
        [A, Rest2] when A =/= <<>> ->
            case binary:split(Rest2, <<" ">>) of
                [B, C] when B =/= <<>>, C =/= <<>> ->
                    case binary:match(C, <<" ">>) of
                        nomatch -> Fun(A, B, C);
                        _ -> parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
                    end;
                _ -> parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
            end;
        _ ->
            parse_tokens_line(<<Cmd/binary, " ", Rest/binary>>)
    end.

parse_tokens_line(<<>>) -> {error, <<"empty command">>};
parse_tokens_line(Line) ->
    Tokens = binary:split(Line, <<" ">>, [global, trim_all]),
    case Tokens of
        [] -> {error, <<"empty command">>};
        _ -> parse_tokens(Tokens, false)
    end.

%% Shared token dispatch. V2=true: values/messages are binary
%% (0..1 MiB), HELLO is unknown (no downgrade).
parse_tokens([<<"PING">>], _V2) -> {status, <<"PONG">>};
parse_tokens([<<"SET">>, Key, Value], V2) -> do_set(Key, Value, V2);
parse_tokens([<<"GET">>, Key], V2) -> do_get(Key, V2);
parse_tokens([<<"DEL">>, Key], _V2) -> do_del(Key);
parse_tokens([<<"INCR">>, Key], _V2) -> do_incr(Key);
parse_tokens([<<"INCRBY">>, Key, Delta], _V2) -> do_incrby(Key, Delta);
parse_tokens([<<"DECR">>, Key], _V2) -> do_decr(Key, <<"1">>);
parse_tokens([<<"DECR">>, Key, Delta], _V2) -> do_decr(Key, Delta);
parse_tokens([<<"ADDSET">>, Key, Member], _V2) -> do_addset(Key, Member);
parse_tokens([<<"HASSET">>, Key, Member], _V2) -> do_hasset(Key, Member);
parse_tokens([<<"DELSET">>, Key, Member], _V2) -> do_delset(Key, Member);
parse_tokens([<<"CARD">>, Key], _V2) -> do_card(Key);
parse_tokens([<<"MEMBERS">>, Key], _V2) -> do_members(Key);
parse_tokens([<<"EXPIRE">>, Key, Seconds], _V2) -> do_expire(Key, Seconds);
parse_tokens([<<"TTL">>, Key], _V2) -> do_ttl(Key);
parse_tokens([<<"PUBLISH">>, Channel, Msg], V2) ->
    do_publish(Channel, Msg, V2);
parse_tokens([<<"SUBSCRIBE">>, Channel], _V2) -> do_subscribe(Channel);
parse_tokens([<<"PSUBSCRIBE">>, Pattern], _V2) -> do_psubscribe(Pattern);
parse_tokens([<<"UNSUBSCRIBE">>, Channel], _V2) -> do_unsubscribe(Channel);
parse_tokens([<<"PUNSUBSCRIBE">>, Pattern], _V2) ->
    do_punsubscribe(Pattern);
parse_tokens([<<"CHANNELS">>], _V2) -> do_channels(none);
parse_tokens([<<"CHANNELS">>, Pattern], _V2) -> do_channels(Pattern);
parse_tokens([<<"HSET">>, Key, Field, Value], V2) ->
    do_hset(Key, Field, Value, V2);
parse_tokens([<<"HGET">>, Key, Field], V2) -> do_hget(Key, Field, V2);
parse_tokens([<<"HDEL">>, Key, Field], _V2) -> do_hdel(Key, Field);
parse_tokens([<<"HGETALL">>, Key], V2) -> do_hgetall(Key, V2);
parse_tokens([<<"HLEN">>, Key], _V2) -> do_hlen(Key);
parse_tokens([<<"HINCRBY">>, Key, Field, Delta], _V2) ->
    do_hincrby(Key, Field, Delta);
parse_tokens([<<"HELLO">>], false) -> {hello, none};
parse_tokens([<<"HELLO">>, Version], false) -> {hello, Version};
parse_tokens([<<"CRASH">>], _V2) -> {crash};
parse_tokens([<<"QUIT">>], _V2) -> {quit};
parse_tokens([Cmd | _], V2) ->
    case is_known(Cmd, V2) of
        true ->
            {error, <<"wrong number of arguments for ", Cmd/binary>>};
        false ->
            %% Never reflect raw client bytes back (log/terminal
            %% injection via control bytes in the command token).
            {error, <<"unknown command">>}
    end.

is_known(<<"HELLO">>, true) -> false;
is_known(Cmd, _V2) ->
    lists:member(Cmd, [<<"PING">>, <<"SET">>, <<"GET">>, <<"DEL">>,
                       <<"INCR">>, <<"INCRBY">>, <<"DECR">>,
                       <<"ADDSET">>, <<"HASSET">>, <<"DELSET">>,
                       <<"CARD">>, <<"MEMBERS">>, <<"EXPIRE">>,
                       <<"TTL">>, <<"PUBLISH">>, <<"SUBSCRIBE">>,
                       <<"PSUBSCRIBE">>, <<"UNSUBSCRIBE">>,
                       <<"PUNSUBSCRIBE">>, <<"CHANNELS">>,
                       <<"HSET">>, <<"HGET">>, <<"HDEL">>,
                       <<"HGETALL">>, <<"HLEN">>, <<"HINCRBY">>,
                       <<"HELLO">>, <<"CRASH">>, <<"QUIT">>]).

%% Keys/channels/members/fields/patterns: single tokens,
%% printable ASCII, 1-256 bytes. V1 values/messages: same
%% rule, 1-4096 bytes. V2 values/messages: arbitrary bytes,
%% 0..1 MiB.
valid_token(T) -> beat_kv:valid_token(T).
valid_value(V) -> beat_kv:valid_value(V).

check_token(T) ->
    case valid_token(T) of
        true -> ok;
        false -> {error, <<"key must be printable ASCII, 1-256 bytes">>}
    end.

check_value(V, false) ->
    case valid_value(V) of
        true -> ok;
        false -> {error, <<"value must be printable ASCII, 1-4096 bytes">>}
    end;
check_value(V, true) ->
    case beat_kv:valid_binary_value(V) of
        true -> ok;
        false -> {error, <<"value must be 0-1048576 bytes">>}
    end.

check_pattern(P) ->
    case check_token(P) of
        ok ->
            case beat_pubsub:valid_pattern(P) of
                true -> ok;
                false -> {error, <<"invalid pattern">>}
            end;
        E -> E
    end.

%% Decimal integer token: optional leading '-', digits only, no
%% '+' sign, no leading zeros except "0" itself ("-0" is 0).
%% Range is checked by the caller against the command's bounds.
parse_int(<<"-", Rest/binary>>) ->
    case parse_uint(Rest) of
        {ok, N} -> {ok, -N};
        error -> error
    end;
parse_int(Bin) -> parse_uint(Bin).

parse_uint(<<"0">>) -> {ok, 0};
parse_uint(<<C, _/binary>> = Bin) when C >= $1, C =< $9 ->
    case valid_digits(Bin) of
        true -> {ok, binary_to_integer(Bin)};
        false -> error
    end;
parse_uint(_) -> error.

valid_digits(<<>>) -> true;
valid_digits(<<C, Rest/binary>>) when C >= $0, C =< $9 ->
    valid_digits(Rest);
valid_digits(_) -> false.

-define(INT_ERROR, <<"value is not an integer or out of range">>).
-define(MAX_I64, 9223372036854775807).
-define(MIN_I64, -9223372036854775808).

do_set(Key, Value, V2) ->
    case check_token(Key) of
        ok ->
            case check_value(Value, V2) of
                ok -> ok = beat_kv:set(Key, Value), {status, <<"OK">>};
                E -> E
            end;
        E -> E
    end.

do_get(Key, V2) ->
    case check_token(Key) of
        ok ->
            case beat_kv:get(Key) of
                {ok, Value} ->
                    case V2 orelse beat_kv:v1_representable(Value) of
                        true -> {bulk, Value};
                        false -> {error, <<"value requires HELLO 2">>}
                    end;
                not_found -> {bulk, nil}
            end;
        E -> E
    end.

do_del(Key) ->
    case check_token(Key) of
        ok -> {int, beat_kv:del(Key)};
        E -> E
    end.

do_incr(Key) ->
    case check_token(Key) of
        ok -> counter_reply(beat_kv:incr(Key));
        E -> E
    end.

counter_reply({error, overflow}) ->
    {error, <<"increment or decrement would overflow">>};
counter_reply(N) when is_integer(N) ->
    {int, N}.

do_incrby(Key, DeltaBin) ->
    case check_token(Key) of
        ok ->
            case parse_int(DeltaBin) of
                {ok, Delta} when Delta >= ?MIN_I64, Delta =< ?MAX_I64 ->
                    counter_reply(beat_kv:incrby(Key, Delta));
                _ -> {error, ?INT_ERROR}
            end;
        E -> E
    end.

do_decr(Key, DeltaBin) ->
    case check_token(Key) of
        ok ->
            case parse_int(DeltaBin) of
                {ok, Delta} when Delta >= 0, Delta =< ?MAX_I64 ->
                    counter_reply(beat_kv:decr(Key, Delta));
                {ok, _Negative} ->
                    {error, <<"decrement delta must not be negative">>};
                _ -> {error, ?INT_ERROR}
            end;
        E -> E
    end.

do_expire(Key, SecondsBin) ->
    case check_token(Key) of
        ok ->
            case parse_int(SecondsBin) of
                {ok, Seconds} when Seconds >= 0,
                                   Seconds =< 2147483647 ->
                    {int, beat_kv:expire(Key, Seconds)};
                {ok, _OutOfRange} ->
                    {error, <<"invalid expire time">>};
                error -> {error, ?INT_ERROR}
            end;
        E -> E
    end.

do_ttl(Key) ->
    case check_token(Key) of
        ok -> {int, beat_kv:ttl(Key)};
        E -> E
    end.

do_card(Key) ->
    case check_token(Key) of
        ok -> {int, beat_kv:card(Key)};
        E -> E
    end.

do_members(Key) ->
    case check_token(Key) of
        ok -> {array, beat_kv:members(Key)};
        E -> E
    end.

do_delset(Key, Member) ->
    case check_token(Key) of
        ok ->
            case check_token(Member) of
                ok -> {int, beat_kv:delset(Key, Member)};
                E -> E
            end;
        E -> E
    end.

do_publish(Channel, Msg, V2) ->
    case check_token(Channel) of
        ok ->
            case check_value(Msg, V2) of
                ok -> {int, beat_pubsub:publish(Channel, Msg)};
                E -> E
            end;
        E -> E
    end.

do_subscribe(Channel) ->
    case check_token(Channel) of
        ok -> {subscribe, Channel};
        E -> E
    end.

do_psubscribe(Pattern) ->
    case check_pattern(Pattern) of
        ok -> {psubscribe, Pattern};
        E -> E
    end.

do_unsubscribe(Channel) ->
    case check_token(Channel) of
        ok -> {unsubscribe, Channel};
        E -> E
    end.

do_punsubscribe(Pattern) ->
    case check_pattern(Pattern) of
        ok -> {punsubscribe, Pattern};
        E -> E
    end.

do_channels(none) ->
    {array, beat_pubsub:channels(none)};
do_channels(Pattern) ->
    case check_pattern(Pattern) of
        ok -> {array, beat_pubsub:channels(Pattern)};
        E -> E
    end.

do_addset(Key, Member) ->
    case check_token(Key) of
        ok ->
            case check_token(Member) of
                ok -> ok = beat_kv:addset(Key, Member), {status, <<"OK">>};
                E -> E
            end;
        E -> E
    end.

do_hasset(Key, Member) ->
    case check_token(Key) of
        ok ->
            case check_token(Member) of
                ok ->
                    case beat_kv:hasset(Key, Member) of
                        true -> {int, 1};
                        false -> {int, 0}
                    end;
                E -> E
            end;
        E -> E
    end.

do_hset(Key, Field, Value, V2) ->
    case check_token(Key) of
        ok ->
            case check_token(Field) of
                ok ->
                    case check_value(Value, V2) of
                        ok -> {int, beat_kv:hset(Key, Field, Value)};
                        E -> E
                    end;
                E -> E
            end;
        E -> E
    end.

do_hget(Key, Field, V2) ->
    case check_token(Key) of
        ok ->
            case check_token(Field) of
                ok ->
                    case beat_kv:hget(Key, Field) of
                        {ok, Value} ->
                            case V2 orelse
                                 beat_kv:v1_representable(Value) of
                                true -> {bulk, Value};
                                false ->
                                    {error, <<"value requires HELLO 2">>}
                            end;
                        not_found -> {bulk, nil}
                    end;
                E -> E
            end;
        E -> E
    end.

do_hdel(Key, Field) ->
    case check_token(Key) of
        ok ->
            case check_token(Field) of
                ok -> {int, beat_kv:hdel(Key, Field)};
                E -> E
            end;
        E -> E
    end.

do_hgetall(Key, V2) ->
    case check_token(Key) of
        ok ->
            Pairs = beat_kv:hgetall(Key),
            Representable = V2 orelse
                lists:all(fun({_F, V}) -> beat_kv:v1_representable(V) end,
                          Pairs),
            case Representable of
                true ->
                    {array, lists:flatmap(fun({F, V}) -> [F, V] end,
                                          Pairs)};
                false -> {error, <<"value requires HELLO 2">>}
            end;
        E -> E
    end.

do_hlen(Key) ->
    case check_token(Key) of
        ok -> {int, beat_kv:hlen(Key)};
        E -> E
    end.

do_hincrby(Key, Field, DeltaBin) ->
    case check_token(Key) of
        ok ->
            case check_token(Field) of
                ok ->
                    case parse_int(DeltaBin) of
                        {ok, Delta} when Delta >= ?MIN_I64,
                                         Delta =< ?MAX_I64 ->
                            case beat_kv:hincrby(Key, Field, Delta) of
                                {error, overflow} ->
                                    {error, <<"increment or decrement would overflow">>};
                                {error, not_integer} ->
                                    {error, <<"hash value is not an integer">>};
                                N -> {int, N}
                            end;
                        _ -> {error, ?INT_ERROR}
                    end;
                E -> E
            end;
        E -> E
    end.

setopts(gen_tcp, Socket, Opts) -> inet:setopts(Socket, Opts);
setopts(ssl, Socket, Opts) -> ssl:setopts(Socket, Opts).
