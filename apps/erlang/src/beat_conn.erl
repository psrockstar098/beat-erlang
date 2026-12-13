%% @doc One actor per TCP connection. A gen_server owning one
%% socket (plain gen_tcp or ssl, via the Transport parameter).
%% Line-packet framing, one command per line. Most replies are
%% one line; MEMBERS is a *-framed multi-line reply and pub/sub
%% deliveries arrive asynchronously as "! channel msg" lines
%% that may interleave with replies. Wire spec: docs/protocol.md.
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
                %% pub/sub channels this connection subscribed to
                %% (registry/monitor cleanup lives in beat_pubsub)
                subs = #{} :: #{binary() => true}}).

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
    %% Async delivery; only for channels this connection holds
    %% (the registry only sends to subscribers, this is belt and
    %% braces against a stale in-flight message).
    case maps:is_key(Channel, S#state.subs) of
        true ->
            send_reply(Transport, Socket,
                       [<<"! ">>, Channel, <<" ">>, Msg], S);
        false ->
            {noreply, S, ?HIBERNATE_AFTER_MS}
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
        true -> handle_command(Data, S);
        false ->
            _ = Transport:send(Socket, <<"-ERR line too long\n">>),
            {stop, normal, S}
    end.

handle_command(Data, #state{socket = Socket, transport = Transport} = S) ->
    Line = strip_line(Data),
    case parse(Line) of
        {quit} ->
            catch Transport:close(Socket),
            {stop, normal, S};
        {crash} ->
            %% Deliberate abnormal exit: supervisor (temporary
            %% child) will not restart us; other actors unaffected.
            exit(connection_crash_requested);
        {reply, Reply} ->
            send_reply(Transport, Socket, Reply, S);
        {subscribe, Channel} ->
            {ok, Count} = beat_pubsub:subscribe(Channel, self()),
            Subs = maps:put(Channel, true, S#state.subs),
            send_reply(Transport, Socket,
                       [<<"+OK ">>, integer_to_binary(Count)],
                       S#state{subs = Subs});
        {error, Msg} ->
            send_reply(Transport, Socket, [<<"-ERR ">>, Msg], S)
    end.

%% A dropped client mid-reply is normal, not a crash: stop quietly
%% instead of badmatch-crashing into the logger (at 50k conns the
%% crash reports alone become the load).
send_reply(Transport, Socket, Reply, S) ->
    case Transport:send(Socket, [Reply, <<"\n">>]) of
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
%% error messages are byte-identical to the slow path.
parse(<<"PING">>) -> {reply, <<"+PONG">>};
parse(<<"CRASH">>) -> {crash};
parse(<<"QUIT">>) -> {quit};
parse(<<"SET ", Rest/binary>>) -> fast2(Rest, fun do_set/2, <<"SET">>);
parse(<<"ADDSET ", Rest/binary>>) -> fast2(Rest, fun do_addset/2, <<"ADDSET">>);
parse(<<"HASSET ", Rest/binary>>) -> fast2(Rest, fun do_hasset/2, <<"HASSET">>);
parse(<<"DELSET ", Rest/binary>>) -> fast2(Rest, fun do_delset/2, <<"DELSET">>);
parse(<<"EXPIRE ", Rest/binary>>) -> fast2(Rest, fun do_expire/2, <<"EXPIRE">>);
parse(<<"INCRBY ", Rest/binary>>) -> fast2(Rest, fun do_incrby/2, <<"INCRBY">>);
parse(<<"PUBLISH ", Rest/binary>>) -> fast2(Rest, fun do_publish/2, <<"PUBLISH">>);
parse(<<"GET ", Rest/binary>>) -> fast1(Rest, fun do_get/1, <<"GET">>);
parse(<<"DEL ", Rest/binary>>) -> fast1(Rest, fun do_del/1, <<"DEL">>);
parse(<<"INCR ", Rest/binary>>) -> fast1(Rest, fun do_incr/1, <<"INCR">>);
parse(<<"TTL ", Rest/binary>>) -> fast1(Rest, fun do_ttl/1, <<"TTL">>);
parse(<<"CARD ", Rest/binary>>) -> fast1(Rest, fun do_card/1, <<"CARD">>);
parse(<<"MEMBERS ", Rest/binary>>) -> fast1(Rest, fun do_members/1, <<"MEMBERS">>);
parse(<<"SUBSCRIBE ", Rest/binary>>) ->
    fast1(Rest, fun do_subscribe/1, <<"SUBSCRIBE">>);
parse(<<"DECR ", Rest/binary>>) -> parse_tokens(<<"DECR ", Rest/binary>>);
parse(<<"DECR">>) -> parse_tokens(<<"DECR">>);
parse(Line) -> parse_tokens(Line).

fast1(Rest, Fun, Cmd) ->
    case binary:match(Rest, <<" ">>) of
        nomatch when Rest =/= <<>> -> Fun(Rest);
        _ -> parse_tokens(<<Cmd/binary, " ", Rest/binary>>)
    end.

fast2(Rest, Fun, Cmd) ->
    case binary:split(Rest, <<" ">>) of
        [A, B] when A =/= <<>>, B =/= <<>> ->
            case binary:match(B, <<" ">>) of
                nomatch -> Fun(A, B);
                _ -> parse_tokens(<<Cmd/binary, " ", Rest/binary>>)
            end;
        _ ->
            parse_tokens(<<Cmd/binary, " ", Rest/binary>>)
    end.

parse_tokens(<<>>) -> {error, <<"empty command">>};
parse_tokens(Line) ->
    Tokens = binary:split(Line, <<" ">>, [global, trim_all]),
    case Tokens of
        [] -> {error, <<"empty command">>};
        [<<"PING">>] -> {reply, <<"+PONG">>};
        [<<"SET">>, Key, Value] -> do_set(Key, Value);
        [<<"GET">>, Key] -> do_get(Key);
        [<<"DEL">>, Key] -> do_del(Key);
        [<<"INCR">>, Key] -> do_incr(Key);
        [<<"INCRBY">>, Key, Delta] -> do_incrby(Key, Delta);
        [<<"DECR">>, Key] -> do_decr(Key, <<"1">>);
        [<<"DECR">>, Key, Delta] -> do_decr(Key, Delta);
        [<<"ADDSET">>, Key, Member] -> do_addset(Key, Member);
        [<<"HASSET">>, Key, Member] -> do_hasset(Key, Member);
        [<<"DELSET">>, Key, Member] -> do_delset(Key, Member);
        [<<"CARD">>, Key] -> do_card(Key);
        [<<"MEMBERS">>, Key] -> do_members(Key);
        [<<"EXPIRE">>, Key, Seconds] -> do_expire(Key, Seconds);
        [<<"TTL">>, Key] -> do_ttl(Key);
        [<<"PUBLISH">>, Channel, Msg] -> do_publish(Channel, Msg);
        [<<"SUBSCRIBE">>, Channel] -> do_subscribe(Channel);
        [<<"CRASH">>] -> {crash};
        [<<"QUIT">>] -> {quit};
        [<<"SET">> | _] -> {error, <<"wrong number of arguments for SET">>};
        [<<"GET">> | _] -> {error, <<"wrong number of arguments for GET">>};
        [<<"DEL">> | _] -> {error, <<"wrong number of arguments for DEL">>};
        [<<"INCR">> | _] -> {error, <<"wrong number of arguments for INCR">>};
        [<<"INCRBY">> | _] -> {error, <<"wrong number of arguments for INCRBY">>};
        [<<"DECR">> | _] -> {error, <<"wrong number of arguments for DECR">>};
        [<<"ADDSET">> | _] -> {error, <<"wrong number of arguments for ADDSET">>};
        [<<"HASSET">> | _] -> {error, <<"wrong number of arguments for HASSET">>};
        [<<"DELSET">> | _] -> {error, <<"wrong number of arguments for DELSET">>};
        [<<"CARD">> | _] -> {error, <<"wrong number of arguments for CARD">>};
        [<<"MEMBERS">> | _] -> {error, <<"wrong number of arguments for MEMBERS">>};
        [<<"EXPIRE">> | _] -> {error, <<"wrong number of arguments for EXPIRE">>};
        [<<"TTL">> | _] -> {error, <<"wrong number of arguments for TTL">>};
        [<<"PUBLISH">> | _] -> {error, <<"wrong number of arguments for PUBLISH">>};
        [<<"SUBSCRIBE">> | _] -> {error, <<"wrong number of arguments for SUBSCRIBE">>};
        %% Never reflect raw client bytes back (log/terminal
        %% injection via control bytes in the command token).
        [_Cmd | _] -> {error, <<"unknown command">>}
    end.

%% Keys/channels/members: single tokens, printable ASCII,
%% 1-256 bytes. Values/messages: same rule, 1-4096 bytes.
%% (Tokens never contain spaces -- the split removed them -- so
%% the printable range is effectively 33-126.)
valid_token(T) -> beat_kv:valid_token(T).
valid_value(V) -> beat_kv:valid_value(V).

check_token(T) ->
    case valid_token(T) of
        true -> ok;
        false -> {error, <<"key must be printable ASCII, 1-256 bytes">>}
    end.

check_value(V) ->
    case valid_value(V) of
        true -> ok;
        false -> {error, <<"value must be printable ASCII, 1-4096 bytes">>}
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

do_set(Key, Value) ->
    case check_token(Key) of
        ok ->
            case check_value(Value) of
                ok -> ok = beat_kv:set(Key, Value), {reply, <<"+OK">>};
                E -> E
            end;
        E -> E
    end.

do_get(Key) ->
    case check_token(Key) of
        ok ->
            case beat_kv:get(Key) of
                {ok, Value} -> {reply, [<<"$">>, Value]};
                not_found -> {reply, <<"$-1">>}
            end;
        E -> E
    end.

do_del(Key) ->
    case check_token(Key) of
        ok ->
            N = beat_kv:del(Key),
            {reply, [<<":">>, integer_to_binary(N)]};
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
    {reply, [<<":">>, integer_to_binary(N)]}.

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
                    N = beat_kv:expire(Key, Seconds),
                    {reply, [<<":">>, integer_to_binary(N)]};
                {ok, _OutOfRange} ->
                    {error, <<"invalid expire time">>};
                error -> {error, ?INT_ERROR}
            end;
        E -> E
    end.

do_ttl(Key) ->
    case check_token(Key) of
        ok ->
            N = beat_kv:ttl(Key),
            {reply, [<<":">>, integer_to_binary(N)]};
        E -> E
    end.

do_card(Key) ->
    case check_token(Key) of
        ok ->
            N = beat_kv:card(Key),
            {reply, [<<":">>, integer_to_binary(N)]};
        E -> E
    end.

%% *-framed: "*<n>" then n "$<member>" lines, sorted ascending.
%% send_reply/4 appends the final newline.
do_members(Key) ->
    case check_token(Key) of
        ok ->
            Members = beat_kv:members(Key),
            Lines = [[<<"\n$">>, M] || M <- Members],
            {reply, [<<"*">>, integer_to_binary(length(Members)) | Lines]};
        E -> E
    end.

do_delset(Key, Member) ->
    case check_token(Key) of
        ok ->
            case check_token(Member) of
                ok ->
                    N = beat_kv:delset(Key, Member),
                    {reply, [<<":">>, integer_to_binary(N)]};
                E -> E
            end;
        E -> E
    end.

do_publish(Channel, Msg) ->
    case check_token(Channel) of
        ok ->
            case check_value(Msg) of
                ok ->
                    N = beat_pubsub:publish(Channel, Msg),
                    {reply, [<<":">>, integer_to_binary(N)]};
                E -> E
            end;
        E -> E
    end.

do_subscribe(Channel) ->
    case check_token(Channel) of
        ok -> {subscribe, Channel};
        E -> E
    end.

do_addset(Key, Member) ->
    case check_token(Key) of
        ok ->
            case check_token(Member) of
                ok -> ok = beat_kv:addset(Key, Member), {reply, <<"+OK">>};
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
                        true -> {reply, <<":1">>};
                        false -> {reply, <<":0">>}
                    end;
                E -> E
            end;
        E -> E
    end.

setopts(gen_tcp, Socket, Opts) -> inet:setopts(Socket, Opts);
setopts(ssl, Socket, Opts) -> ssl:setopts(Socket, Opts).
