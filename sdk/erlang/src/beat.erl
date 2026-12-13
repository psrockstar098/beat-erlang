%%%-------------------------------------------------------------------
%%% @doc Beat client SDK for Erlang/OTP. Zero dependencies beyond OTP
%%% (gen_tcp / ssl). In lockstep with sdk/go, sdk/c and sdk/js; see
%%% docs/sdk.md and docs/protocol.md.
%%%
%%% Design: one connection per client handle, and the socket is driven
%%% directly by the calling process -- there is no gen_server hop on
%%% the hot path, so a call costs the same send/recv a hand-written
%%% gen_tcp client pays. Concurrency goes through beat_pool (bounded
%%% exclusive checkout). A client handle must be used by one process
%%% at a time (the pool enforces that); leftover read-buffer state is
%%% kept in the owning process dictionary and travels with the handle
%%% through the pool via detach/1 + attach/2.
%%%
%%% No hidden retries: a failed write may or may not have applied.
%%% reconnect/1 and connect_retry/2 redial only, never replay an
%%% operation.
%%%
%%% Errors are typed tuples:
%%%   {error, {invalid_token, What}}  local validation, nothing sent
%%%   {error, {server, MsgBinary}}    server -ERR, message preserved
%%%   {error, {io, Reason}}           connection dead (handle closed)
%%%   {error, timeout}                deadline hit (handle closed)
%%%   {error, closed}                 local handle already closed
%%%   {error, {protocol, Detail}}     reply off-spec (handle closed)
%%%   {error, {tls, Reason}}          TLS handshake/verify failure
%%% @end
%%%-------------------------------------------------------------------
-module(beat).

-export([connect/0, connect/1, connect/2, connect_retry/1, connect_retry/2,
         reconnect/1, reconnect/2, close/1, is_closed/1,
         ping/1, get/2, set/3, del/2, incr/2, incrby/3, decr/2, decr/3,
         addset/3, hasset/3, delset/3, card/2, members/2,
         expire/3, ttl/2, publish/3,
         subscribe/2, recv_msg/1, recv_msg/2, subscribe_conn/2, subscribe_conn/3,
         command/3, pipeline/2,
         kind/1, dial_retryable/1, default_backoff/0,
         detach/1, attach/2, controlling_process/2]).

-export_type([client/0, opts/0, error/0, cmd/0, result/0]).

-type client() :: {beat_client, reference(), gen_tcp | ssl, term(), map()}.
-type opts() :: map() | [{atom(), term()}].
-type error() :: {error, {invalid_token, term()} | {server, binary()} |
                         {io, term()} | timeout | closed |
                         {protocol, term()} | {tls, term()} | pool_exhausted}.
-type cmd() :: {ping} | {get, token()} | {set, token(), value()} |
               {del, token()} | {incr, token()} | {incrby, token(), integer()} |
               {decr, token()} | {decr, token(), non_neg_integer()} |
               {addset, token(), token()} | {hasset, token(), token()} |
               {delset, token(), token()} | {card, token()} | {members, token()} |
               {expire, token(), non_neg_integer()} | {ttl, token()} |
               {publish, token(), value()}.
-type token() :: binary() | string().
-type value() :: binary() | string().
-type result() :: ok | {ok, term()} | error().

-define(DEFAULT_TIMEOUT, 5000).
%% Longest legal reply line: '$' + 4096-byte value + '\n'. Slack for
%% status/error lines; anything longer without a newline is off-spec.
-define(MAX_LINE, 16384).

%%%===================================================================
%%% Connect / close / reconnect
%%%===================================================================

-spec connect() -> {ok, client()} | error().
connect() -> connect(#{}).

-spec connect(opts()) -> {ok, client()} | error().
connect(Opts0) ->
    Opts = normalize(Opts0),
    Host = host_string(maps:get(host, Opts, "127.0.0.1")),
    Port = maps:get(port, Opts, 5555),
    Timeout = maps:get(timeout, Opts, ?DEFAULT_TIMEOUT),
    case maps:get(tls, Opts, false) of
        false -> dial(gen_tcp, Host, Port, Timeout, Opts);
        TlsOpts -> dial_tls(Host, Port, Timeout, Opts, TlsOpts)
    end.

-spec connect(string() | inet:ip_address(), inet:port_number()) ->
          {ok, client()} | error().
connect(Host, Port) -> connect(#{host => Host, port => Port}).

dial(Mod, Host, Port, Timeout, Opts) ->
    SockOpts = [binary, {packet, raw}, {active, false}, {nodelay, true},
                {buffer, 131072}, {recbuf, 131072}, {sndbuf, 131072},
                {send_timeout, Timeout}, {send_timeout_close, true}],
    case Mod:connect(Host, Port, SockOpts, Timeout) of
        {ok, Sock} ->
            Ref = make_ref(),
            put({beat, Ref}, {<<>>, [], none}),
            {ok, {beat_client, Ref, Mod, Sock, Opts#{host => Host, port => Port}}};
        {error, timeout} -> {error, timeout};
        {error, Reason} -> {error, {io, Reason}}
    end.

dial_tls(Host, Port, Timeout, Opts, TlsOpts0) ->
    ok = ensure_ssl(),
    TlsOpts = normalize(TlsOpts0),
    SslOpts = build_ssl_opts(Host, TlsOpts),
    SockOpts = [binary, {packet, raw}, {active, false}, {nodelay, true},
                {buffer, 131072}, {recbuf, 131072}, {sndbuf, 131072}] ++ SslOpts,
    case ssl:connect(Host, Port, SockOpts, Timeout) of
        {ok, Sock} ->
            Ref = make_ref(),
            put({beat, Ref}, {<<>>, [], none}),
            {ok, {beat_client, Ref, ssl, Sock, Opts#{host => Host, port => Port}}};
        {error, timeout} -> {error, timeout};
        {error, Reason} -> {error, {tls, Reason}}
    end.

%% mTLS client: verify the server by default (CA + hostname/SNI),
%% minimum TLS 1.2, present a client certificate when given --
%% parity with Go Options{TLS} / C beat_tls_options.
build_ssl_opts(Host, T) ->
    Base = [{versions, ['tlsv1.2', 'tlsv1.3']}],
    Verify = case maps:get(insecure_skip_verify, T, false) of
                 true -> [{verify, verify_none}];
                 false ->
                     CA = case maps:get(cacertfile, T, undefined) of
                              undefined ->
                                  case maps:get(cacerts, T, undefined) of
                                      undefined -> [{cacerts, public_key:cacerts_get()}];
                                      Certs -> [{cacerts, Certs}]
                                  end;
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
    Extra = maps:get(ssl_options, T, []),
    Base ++ Verify ++ Cert ++ Key ++ Extra.

ensure_ssl() ->
    case application:ensure_all_started(ssl) of
        {ok, _} -> ok;
        {error, {already_started, _}} -> ok;
        {error, Reason} -> error({tls, Reason})
    end.

-spec close(client()) -> ok.
close({beat_client, Ref, Mod, Sock, _Opts}) ->
    case get({beat, Ref}) of
        closed -> ok;
        _ ->
            %% QUIT has no reply; best effort, then close.
            _ = (catch Mod:send(Sock, <<"QUIT\n">>)),
            _ = (catch Mod:close(Sock)),
            put({beat, Ref}, closed),
            ok
    end.

-spec is_closed(client()) -> boolean().
is_closed({beat_client, Ref, _, _, _}) -> get({beat, Ref}) =:= closed.

%% Dial-only reconnect with bounded backoff. The failed operation is
%% never replayed; re-issuing it is the caller's decision.
-spec reconnect(client()) -> {ok, client()} | error().
reconnect(C) -> reconnect(C, default_backoff()).

-spec reconnect(client(), map()) -> {ok, client()} | error().
reconnect({beat_client, Ref, _Mod, _Sock, Opts}, Backoff) ->
    _ = close({beat_client, Ref, _Mod, _Sock, Opts}),
    erase({beat, Ref}),
    connect_retry(Opts, Backoff).

-spec connect_retry(opts()) -> {ok, client()} | error().
connect_retry(Opts) -> connect_retry(Opts, default_backoff()).

-spec connect_retry(opts(), map()) -> {ok, client()} | error().
connect_retry(Opts, Backoff) ->
    Attempts = maps:get(attempts, Backoff, 5),
    connect_retry(Opts, Backoff, Attempts, maps:get(initial_ms, Backoff, 100)).

connect_retry(Opts, _Backoff, 1, _Delay) -> connect(Opts);
connect_retry(Opts, Backoff, N, Delay) ->
    case connect(Opts) of
        {ok, C} -> {ok, C};
        {error, _} = Err ->
            case dial_retryable(Err) of
                false -> Err;
                true ->
                    Jitter = Delay div 4,
                    Sleep = Delay - Jitter + rand:uniform(2 * Jitter + 1) - 1,
                    timer:sleep(max(0, Sleep)),
                    Cap = maps:get(max_ms, Backoff, 5000),
                    connect_retry(Opts, Backoff, N - 1, min(Cap, Delay * 2))
            end
    end.

%% Default policy, same as Go/C: 5 attempts, 100 ms doubling to a
%% 5 s cap, +/-25% jitter.
-spec default_backoff() -> map().
default_backoff() -> #{attempts => 5, initial_ms => 100, max_ms => 5000}.

%% Classify an error the way beat.Kind / beat_status_str do.
-spec kind(error() | ok | {ok, term()}) -> atom().
kind(ok) -> ok;
kind({ok, _}) -> ok;
kind({error, {invalid_token, _}}) -> invalid_token;
kind({error, {server, _}}) -> server;
kind({error, {io, _}}) -> io;
kind({error, timeout}) -> timeout;
kind({error, closed}) -> closed;
kind({error, {protocol, _}}) -> protocol;
kind({error, {tls, _}}) -> tls;
kind({error, pool_exhausted}) -> pool_exhausted;
kind(_) -> unknown.

%% Only dial-retryable failures (io/timeout) are retried; TLS verify
%% failures, invalid tokens and server errors stop immediately.
-spec dial_retryable(error()) -> boolean().
dial_retryable({error, {io, _}}) -> true;
dial_retryable({error, timeout}) -> true;
dial_retryable(_) -> false.

%%%===================================================================
%%% Operations
%%%===================================================================

-spec ping(client()) -> ok | error().
ping(C) -> op(C, {ping}).

-spec get(client(), token()) -> {ok, binary() | undefined} | error().
get(C, K) -> op(C, {get, K}).

-spec set(client(), token(), value()) -> ok | error().
set(C, K, V) -> op(C, {set, K, V}).

-spec del(client(), token()) -> {ok, boolean()} | error().
del(C, K) -> op(C, {del, K}).

-spec incr(client(), token()) -> {ok, integer()} | error().
incr(C, K) -> op(C, {incr, K}).

-spec incrby(client(), token(), integer()) -> {ok, integer()} | error().
incrby(C, K, D) -> op(C, {incrby, K, D}).

-spec decr(client(), token()) -> {ok, integer()} | error().
decr(C, K) -> op(C, {decr, K}).

-spec decr(client(), token(), non_neg_integer()) -> {ok, integer()} | error().
decr(C, K, D) -> op(C, {decr, K, D}).

-spec addset(client(), token(), token()) -> ok | error().
addset(C, K, M) -> op(C, {addset, K, M}).

-spec hasset(client(), token(), token()) -> {ok, boolean()} | error().
hasset(C, K, M) -> op(C, {hasset, K, M}).

-spec delset(client(), token(), token()) -> {ok, boolean()} | error().
delset(C, K, M) -> op(C, {delset, K, M}).

-spec card(client(), token()) -> {ok, non_neg_integer()} | error().
card(C, K) -> op(C, {card, K}).

-spec members(client(), token()) -> {ok, [binary()]} | error().
members(C, K) -> op(C, {members, K}).

-spec expire(client(), token(), non_neg_integer()) -> {ok, boolean()} | error().
expire(C, K, Secs) -> op(C, {expire, K, Secs}).

-spec ttl(client(), token()) -> {ok, integer()} | error().
ttl(C, K) -> op(C, {ttl, K}).

-spec publish(client(), token(), value()) -> {ok, non_neg_integer()} | error().
publish(C, Chan, Msg) -> op(C, {publish, Chan, Msg}).

%% Subscribe on this connection. Deliveries ("! chan msg") may
%% interleave with replies; the SDK stashes any that arrive during a
%% normal operation and hands them out via recv_msg/1,2 in order.
%% For a dedicated push connection use subscribe_conn/2,3.
-spec subscribe(client(), token()) -> {ok, non_neg_integer()} | error().
subscribe(C, Chan) -> op(C, {subscribe, Chan}).

-spec recv_msg(client()) -> {ok, binary(), binary()} | error().
recv_msg(C) -> recv_msg(C, undefined).

-spec recv_msg(client(), timeout()) -> {ok, binary(), binary()} | error().
recv_msg({beat_client, Ref, _, _, Opts} = C, Timeout0) ->
    case get({beat, Ref}) of
        closed -> {error, closed};
        {_Buf, [{Chan, Msg} | Rest], _Prep} = State ->
            put({beat, Ref}, setelement(2, State, Rest)),
            {ok, Chan, Msg};
        _ ->
            Timeout = case Timeout0 of
                          undefined -> maps:get(timeout, Opts, ?DEFAULT_TIMEOUT);
                          T -> T
                      end,
            Deadline = deadline(Timeout),
            %% No request is outstanding, so a timeout here does not
            %% desync the stream: keep the connection (and any
            %% partial line) for the next recv_msg.
            case read_reply(C, Deadline, keep_on_timeout, deliver) of
                {ok, {delivery, Chan, Msg}} -> {ok, Chan, Msg};
                {ok, Other} -> {error, {protocol, {unexpected_reply, Other}}};
                {error, _} = Err -> Err
            end
    end.

%% Dedicated subscription connection: spawns a receiver process that
%% owns its own connection and forwards {beat_msg, Chan, Msg} to Pid
%% (default: caller). Returns {ok, SubPid}; stop it with
%% exit(SubPid, shutdown) or by closing via beat:close on... the
%% receiver owns the handle, so send it the atom `beat_close'.
-spec subscribe_conn(opts(), token()) -> {ok, pid()} | error().
subscribe_conn(Opts, Chan) -> subscribe_conn(Opts, Chan, self()).

-spec subscribe_conn(opts(), token(), pid()) -> {ok, pid()} | error().
subscribe_conn(Opts, Chan, Pid) ->
    Parent = self(),
    Sub = spawn(fun() -> sub_init(Parent, Opts, Chan, Pid) end),
    receive
        {beat_sub_ready, Sub, Result} -> Result
    after 10000 ->
        exit(Sub, kill),
        {error, timeout}
    end.

sub_init(Parent, Opts, Chan, Pid) ->
    case connect(Opts) of
        {ok, C} ->
            case subscribe(C, Chan) of
                {ok, _N} ->
                    Parent ! {beat_sub_ready, self(), {ok, self()}},
                    sub_loop(C, Pid);
                {error, _} = Err ->
                    Parent ! {beat_sub_ready, self(), Err},
                    close(C)
            end;
        {error, _} = Err ->
            Parent ! {beat_sub_ready, self(), Err}
    end.

sub_loop(C, Pid) ->
    %% Poll with a bounded recv so beat_close is honoured promptly.
    case recv_msg(C, 500) of
        {ok, Chan, Msg} ->
            Pid ! {beat_msg, Chan, Msg},
            sub_loop(C, Pid);
        {error, timeout} ->
            receive beat_close -> close(C), ok
            after 0 -> sub_loop(C, Pid)
            end;
        {error, _} = Err ->
            Pid ! {beat_sub_error, Err},
            ok
    end.

%% Generic command: any protocol verb, generic reply parse
%% (+status / $bulk / :int / *array). New server commands work
%% without an SDK update; unknown ones surface the server -ERR.
-spec command(client(), token(), [token() | value() | integer()]) ->
          {ok, term()} | error().
command(C, Name, Args) -> op(C, {command, Name, Args}).

%%%===================================================================
%%% Pipeline: one write, N replies in order. An invalid token
%%% anywhere sends nothing. Partial failure returns the results
%%% received plus the error filled in for the rest.
%%%===================================================================

-spec pipeline(client(), [cmd()]) -> {ok, [result()]} | error().
pipeline({beat_client, Ref, Mod, Sock, Opts} = C, Cmds) ->
    case get({beat, Ref}) of
        closed -> {error, closed};
        {_Buf, _Msgs, {pipe, Cmds, Io, Kinds}} ->
            run_pipeline(C, Mod, Sock, Opts, Io, Kinds);
        {Buf, Msgs, _Prep} ->
            case build_pipeline(Cmds, [], []) of
                {ok, Io, Kinds} ->
                    put({beat, Ref}, {Buf, Msgs, {pipe, Cmds, Io, Kinds}}),
                    run_pipeline(C, Mod, Sock, Opts, Io, Kinds);
                {error, _} = Err -> Err
            end
    end.

run_pipeline(C, Mod, Sock, Opts, Io, Kinds) ->
    Timeout = maps:get(timeout, Opts, ?DEFAULT_TIMEOUT),
    Deadline = deadline(Timeout),
    case send_all(C, Mod, Sock, Io) of
        ok -> read_pipeline(C, Deadline, Kinds, []);
        {error, _} = Err -> {ok, [Err || _ <- Kinds]}
    end.

read_pipeline({beat_client, Ref, Mod, Sock, _} = C, Deadline, Kinds, []) ->
    {Buf, Msgs, Prep} = get({beat, Ref}),
    case pipe_loop(C, Deadline, Kinds, Buf, Msgs, []) of
        {ok, Results, RestBuf, Msgs1} ->
            put({beat, Ref}, {RestBuf, Msgs1, Prep}),
            {ok, Results};
        {error, Err, Results} ->
            kill(Ref, Mod, Sock),
            {ok, Results ++ [Err || _ <- lists:seq(1, length(Kinds) - length(Results))]}
    end.

pipe_loop(_C, _Deadline, [], Buf, Msgs, Acc) ->
    {ok, lists:reverse(Acc), Buf, Msgs};
pipe_loop(C, Deadline, [Kind | Rest] = Kinds, Buf, Msgs, Acc) ->
    case parse_reply(Buf) of
        {ok, {delivery, Chan, Msg}, RestBuf} ->
            pipe_loop(C, Deadline, Kinds, RestBuf, Msgs ++ [{Chan, Msg}], Acc);
        {ok, Reply, RestBuf} ->
            pipe_loop(C, Deadline, Rest, RestBuf, Msgs,
                      [convert(Kind, Reply) | Acc]);
        incomplete when byte_size(Buf) > ?MAX_LINE ->
            {error, {error, {protocol, line_too_long}}, lists:reverse(Acc)};
        incomplete ->
            {beat_client, _Ref, Mod, Sock, _} = C,
            case remaining(Deadline) of
                0 -> {error, {error, timeout}, lists:reverse(Acc)};
                Rem ->
                    case Mod:recv(Sock, 0, Rem) of
                        {ok, Data} ->
                            pipe_loop(C, Deadline, Kinds,
                                      <<Buf/binary, Data/binary>>, Msgs, Acc);
                        {error, timeout} ->
                            {error, {error, timeout}, lists:reverse(Acc)};
                        {error, Reason} ->
                            {error, {error, {io, Reason}}, lists:reverse(Acc)}
                    end
            end;
        {error, Detail} ->
            {error, {error, {protocol, Detail}}, lists:reverse(Acc)}
    end.

build_pipeline([], IoAcc, KindAcc) ->
    {ok, lists:reverse(IoAcc), lists:reverse(KindAcc)};
build_pipeline([Cmd | Rest], IoAcc, KindAcc) ->
    case build_cmd(Cmd) of
        {ok, Io, Kind} -> build_pipeline(Rest, [Io | IoAcc], [Kind | KindAcc]);
        {error, _} = Err -> Err
    end.

%%%===================================================================
%%% Core op path
%%%===================================================================

op({beat_client, Ref, Mod, Sock, Opts} = C, Cmd) ->
    case get({beat, Ref}) of
        closed -> {error, closed};
        {_Buf, _Msgs, {Cmd, Io, Kind}} ->
            run_op(C, Mod, Sock, Opts, Io, Kind);
        {Buf, Msgs, _Prep} ->
            case build_cmd(Cmd) of
                {ok, Io, Kind} ->
                    put({beat, Ref}, {Buf, Msgs, {Cmd, Io, Kind}}),
                    run_op(C, Mod, Sock, Opts, Io, Kind);
                {error, _} = Err -> Err
            end
    end.

run_op(C, Mod, Sock, Opts, Io, Kind) ->
    Timeout = maps:get(timeout, Opts, ?DEFAULT_TIMEOUT),
    case send_all(C, Mod, Sock, Io) of
        ok ->
            case read_reply(C, deadline(Timeout)) of
                {ok, Reply} -> convert(Kind, Reply);
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end.

send_all({beat_client, Ref, _, _, _}, Mod, Sock, Io) ->
    case Mod:send(Sock, Io) of
        ok -> ok;
        {error, timeout} -> kill(Ref, Mod, Sock), {error, timeout};
        {error, closed} -> kill(Ref, Mod, Sock), {error, {io, closed}};
        {error, Reason} -> kill(Ref, Mod, Sock), {error, {io, Reason}}
    end.

%% A timeout/IO/protocol failure desyncs the reply stream: the
%% connection is closed, never silently reused. Reconnect is
%% explicit and dial-only.
kill(Ref, Mod, Sock) ->
    _ = (catch Mod:close(Sock)),
    put({beat, Ref}, closed),
    ok.

deadline(infinity) -> infinity;
deadline(Ms) -> erlang:monotonic_time(millisecond) + Ms.

remaining(infinity) -> infinity;
remaining(Deadline) ->
    case Deadline - erlang:monotonic_time(millisecond) of
        R when R > 0 -> R;
        _ -> 0
    end.

%%%===================================================================
%%% Reply reader/parser. Buffer lives in the process dictionary;
%%% deliveries interleaved with replies are stashed for recv_msg.
%%%===================================================================

read_reply(C, Deadline) -> read_reply(C, Deadline, kill_on_timeout, stash).

read_reply({beat_client, Ref, Mod, Sock, _Opts} = C, Deadline, OnTimeout, Mode) ->
    {Buf, Msgs, Prep} = get({beat, Ref}),
    case parse_reply(Buf) of
        {ok, {delivery, Chan, Msg}, Rest} when Mode =:= deliver ->
            put({beat, Ref}, {Rest, Msgs, Prep}),
            {ok, {delivery, Chan, Msg}};
        {ok, {delivery, Chan, Msg}, Rest} ->
            put({beat, Ref}, {Rest, Msgs ++ [{Chan, Msg}], Prep}),
            read_reply(C, Deadline, OnTimeout, Mode);
        {ok, Reply, Rest} ->
            put({beat, Ref}, {Rest, Msgs, Prep}),
            {ok, Reply};
        incomplete ->
            case byte_size(Buf) > ?MAX_LINE of
                true ->
                    kill(Ref, Mod, Sock),
                    {error, {protocol, line_too_long}};
                false ->
                    recv_more(C, Deadline, Buf, Msgs, Prep, OnTimeout, Mode)
            end;
        {error, Detail} ->
            kill(Ref, Mod, Sock),
            {error, {protocol, Detail}}
    end.

recv_more({beat_client, Ref, Mod, Sock, _} = C, Deadline, Buf, Msgs, Prep,
          OnTimeout, Mode) ->
    case remaining(Deadline) of
        0 ->
            case OnTimeout of kill_on_timeout -> kill(Ref, Mod, Sock); _ -> ok end,
            {error, timeout};
        Rem ->
            case Mod:recv(Sock, 0, Rem) of
                {ok, Data} ->
                    put({beat, Ref}, {<<Buf/binary, Data/binary>>, Msgs, Prep}),
                    read_reply(C, Deadline, OnTimeout, Mode);
                {error, timeout} ->
                    case OnTimeout of
                        kill_on_timeout -> kill(Ref, Mod, Sock);
                        _ -> ok
                    end,
                    {error, timeout};
                {error, closed} ->
                    kill(Ref, Mod, Sock),
                    {error, {io, closed}};
                {error, Reason} ->
                    kill(Ref, Mod, Sock),
                    {error, {io, Reason}}
            end
    end.

%% parse_reply(Bin) -> {ok, Reply, Rest} | incomplete | {error, D}
%% Reply: {status, Bin} | {bulk, Bin | undefined} | {int, Int} |
%%        {array, [Bin]} | {server_error, Msg} | {delivery, Chan, Msg}
parse_reply(<<>>) -> incomplete;
parse_reply(<<"+PONG\n", Rest/binary>>) -> {ok, {status, <<"PONG">>}, Rest};
parse_reply(<<"+OK\n", Rest/binary>>) -> {ok, {status, <<"OK">>}, Rest};
parse_reply(<<":1\n", Rest/binary>>) -> {ok, {int, 1}, Rest};
parse_reply(<<":0\n", Rest/binary>>) -> {ok, {int, 0}, Rest};
parse_reply(<<"$-1\n", Rest/binary>>) -> {ok, {bulk, undefined}, Rest};
parse_reply(<<"+", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, L, Rest1} -> {ok, {status, L}, Rest1}
    end;
parse_reply(<<"$", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, L, Rest1} -> {ok, {bulk, L}, Rest1}
    end;
parse_reply(<<":", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, L, Rest1} ->
            case catch binary_to_integer(L) of
                I when is_integer(I) -> {ok, {int, I}, Rest1};
                _ -> {error, {bad_integer, L}}
            end
    end;
parse_reply(<<"-ERR ", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, L, Rest1} -> {ok, {server_error, L}, Rest1}
    end;
parse_reply(<<"-", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, L, Rest1} -> {ok, {server_error, L}, Rest1}
    end;
parse_reply(<<"*", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, NBin, Rest1} ->
            case catch binary_to_integer(NBin) of
                N when is_integer(N), N >= 0 -> parse_array(N, Rest1, []);
                _ -> {error, {bad_array_header, NBin}}
            end
    end;
parse_reply(<<"! ", Rest/binary>>) ->
    case take_line(Rest) of
        incomplete -> incomplete;
        {ok, Line, Rest1} ->
            case binary:split(Line, <<" ">>) of
                [Chan, Msg] -> {ok, {delivery, Chan, Msg}, Rest1};
                _ -> {error, {bad_delivery, Line}}
            end
    end;
parse_reply(Bin) ->
    case binary:match(Bin, <<"\n">>) of
        nomatch when byte_size(Bin) < 8 -> incomplete;
        _ -> {error, {bad_reply_prefix, binary:part(Bin, 0, min(16, byte_size(Bin)))}}
    end.

parse_array(0, Rest, Acc) -> {ok, {array, lists:reverse(Acc)}, Rest};
parse_array(N, Bin, Acc) ->
    case Bin of
        <<"$", Rest/binary>> ->
            case take_line(Rest) of
                incomplete -> incomplete;
                {ok, Item, Rest1} -> parse_array(N - 1, Rest1, [Item | Acc])
            end;
        <<>> -> incomplete;
        _ -> {error, bad_array_item}
    end.

take_line(Bin) ->
    case binary:match(Bin, <<"\n">>) of
        nomatch -> incomplete;
        {Pos, 1} ->
            <<L:Pos/binary, "\n", Rest/binary>> = Bin,
            {ok, strip_cr(L), Rest}
    end.

strip_cr(<<>>) -> <<>>;
strip_cr(Bin) ->
    case binary:last(Bin) of
        $\r -> binary:part(Bin, 0, byte_size(Bin) - 1);
        _ -> Bin
    end.

%% Convert a generic reply to the typed result for the command kind.
convert(_Kind, {server_error, Msg}) -> {error, {server, Msg}};
convert(ping, {status, <<"PONG">>}) -> ok;
convert(status_ok, {status, <<"OK">>}) -> ok;
convert(bulk, {bulk, V}) -> {ok, V};
convert(int, {int, I}) -> {ok, I};
convert(bool, {int, 1}) -> {ok, true};
convert(bool, {int, 0}) -> {ok, false};
convert(array, {array, Items}) -> {ok, Items};
convert(subscribe, {status, <<"OK ", N/binary>>}) ->
    case catch binary_to_integer(N) of
        I when is_integer(I) -> {ok, I};
        _ -> {error, {protocol, {bad_subscribe_reply, N}}}
    end;
convert(subscribe, {status, <<"OK">>}) -> {ok, 1};
convert(generic, {status, S}) -> {ok, S};
convert(generic, {bulk, V}) -> {ok, V};
convert(generic, {int, I}) -> {ok, I};
convert(generic, {array, Items}) -> {ok, Items};
convert(Kind, Reply) -> {error, {protocol, {unexpected_reply, Kind, Reply}}}.

%%%===================================================================
%%% Command building + validation (mirrors the server, so bad tokens
%%% fail locally with a typed error instead of a round trip).
%%% Prepared-line cache: the last command / pipeline shape is kept
%%% built+validated in the process dictionary; repeats skip both.
%%%===================================================================

build_cmd({ping}) -> {ok, <<"PING\n">>, ping};
build_cmd({get, K}) -> tok(K, fun(Kb) -> [<<"GET ">>, Kb, <<"\n">>] end, bulk);
build_cmd({set, K, V}) ->
    tok(K, fun(Kb) -> val(V, fun(Vb) -> [<<"SET ">>, Kb, <<" ">>, Vb, <<"\n">>] end) end,
        status_ok);
build_cmd({del, K}) -> tok(K, fun(Kb) -> [<<"DEL ">>, Kb, <<"\n">>] end, bool);
build_cmd({incr, K}) -> tok(K, fun(Kb) -> [<<"INCR ">>, Kb, <<"\n">>] end, int);
build_cmd({incrby, K, D}) ->
    case valid_int(D) of
        true -> tok(K, fun(Kb) -> [<<"INCRBY ">>, Kb, <<" ">>,
                                    integer_to_binary(D), <<"\n">>] end, int);
        false -> {error, {invalid_token, {incrby_delta, D}}}
    end;
build_cmd({decr, K}) -> tok(K, fun(Kb) -> [<<"DECR ">>, Kb, <<"\n">>] end, int);
build_cmd({decr, K, D}) ->
    case valid_int(D) andalso D >= 0 of
        true -> tok(K, fun(Kb) -> [<<"DECR ">>, Kb, <<" ">>,
                                    integer_to_binary(D), <<"\n">>] end, int);
        false -> {error, {invalid_token, {decr_delta, D}}}
    end;
build_cmd({addset, K, M}) -> pair(K, M, <<"ADDSET ">>, status_ok);
build_cmd({hasset, K, M}) -> pair(K, M, <<"HASSET ">>, bool);
build_cmd({delset, K, M}) -> pair(K, M, <<"DELSET ">>, bool);
build_cmd({card, K}) -> tok(K, fun(Kb) -> [<<"CARD ">>, Kb, <<"\n">>] end, int);
build_cmd({members, K}) -> tok(K, fun(Kb) -> [<<"MEMBERS ">>, Kb, <<"\n">>] end, array);
build_cmd({expire, K, Secs}) ->
    case is_integer(Secs) andalso Secs >= 0 andalso Secs =< 2147483647 of
        true -> tok(K, fun(Kb) -> [<<"EXPIRE ">>, Kb, <<" ">>,
                                    integer_to_binary(Secs), <<"\n">>] end, bool);
        false -> {error, {invalid_token, {expire_seconds, Secs}}}
    end;
build_cmd({ttl, K}) -> tok(K, fun(Kb) -> [<<"TTL ">>, Kb, <<"\n">>] end, int);
build_cmd({publish, Chan, Msg}) ->
    tok(Chan, fun(Cb) -> val(Msg, fun(Mb) -> [<<"PUBLISH ">>, Cb, <<" ">>, Mb, <<"\n">>] end) end,
        int);
build_cmd({subscribe, Chan}) ->
    case to_token(Chan) of
        {ok, Cb} -> {ok, [<<"SUBSCRIBE ">>, Cb, <<"\n">>], subscribe};
        {error, _} = Err -> Err
    end;
build_cmd({command, Name, Args}) ->
    case to_token(Name) of
        {ok, Nb} ->
            case build_args(Args, []) of
                {ok, Io} -> {ok, [Nb, Io, <<"\n">>], generic};
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end;
build_cmd(Other) -> {error, {invalid_token, {unknown_command_shape, Other}}}.

build_args([], Acc) -> {ok, lists:reverse(Acc)};
build_args([A | Rest], Acc) when is_integer(A) ->
    case valid_int(A) of
        true -> build_args(Rest, [[<<" ">>, integer_to_binary(A)] | Acc]);
        false -> {error, {invalid_token, {integer_arg, A}}}
    end;
build_args([A | Rest], Acc) ->
    %% Generic args: allow value-sized tokens (SET via command/3).
    case to_value(A) of
        {ok, B} -> build_args(Rest, [[<<" ">>, B] | Acc]);
        {error, _} = Err -> Err
    end.

pair(K, M, Prefix, Kind) ->
    case to_token(K) of
        {ok, Kb} ->
            case to_token(M) of
                {ok, Mb} -> {ok, [Prefix, Kb, <<" ">>, Mb, <<"\n">>], Kind};
                {error, _} = Err -> Err
            end;
        {error, _} = Err -> Err
    end.

tok(K, Fun, Kind) ->
    case to_token(K) of
        {ok, Kb} ->
            case Fun(Kb) of
                {error, _} = Err -> Err;
                Io -> {ok, Io, Kind}
            end;
        {error, _} = Err -> Err
    end.

val(V, Fun) ->
    case to_value(V) of
        {ok, Vb} -> Fun(Vb);
        {error, _} = Err -> Err
    end.

to_token(B) when is_binary(B) ->
    case valid_bytes(B, 256) of
        true -> {ok, B};
        false -> {error, {invalid_token, B}}
    end;
to_token(L) when is_list(L) ->
    case catch list_to_binary(L) of
        B when is_binary(B) -> to_token(B);
        _ -> {error, {invalid_token, L}}
    end;
to_token(Other) -> {error, {invalid_token, Other}}.

to_value(B) when is_binary(B) ->
    case valid_bytes(B, 4096) of
        true -> {ok, B};
        false -> {error, {invalid_token, value}}
    end;
to_value(L) when is_list(L) ->
    case catch list_to_binary(L) of
        B when is_binary(B) -> to_value(B);
        _ -> {error, {invalid_token, value}}
    end;
to_value(_) -> {error, {invalid_token, value}}.

valid_bytes(B, Max) ->
    Sz = byte_size(B),
    Sz >= 1 andalso Sz =< Max andalso valid_bytes_loop(B).

valid_bytes_loop(<<>>) -> true;
valid_bytes_loop(<<C, Rest/binary>>) when C >= 16#21, C =< 16#7e ->
    valid_bytes_loop(Rest);
valid_bytes_loop(_) -> false.

valid_int(I) ->
    is_integer(I) andalso I >= -9223372036854775808
        andalso I =< 9223372036854775807.

%% Elixir callers pass binaries; gen_tcp/ssl want charlists.
host_string(H) when is_binary(H) -> binary_to_list(H);
host_string(H) -> H.

normalize(M) when is_map(M) -> M;
normalize(L) when is_list(L) -> maps:from_list(L);
normalize(false) -> #{};
normalize(true) -> #{}.

%%%===================================================================
%%% Pool support: state travels with the handle.
%%%===================================================================

%% Detach per-process state (buffer, stashed deliveries, prepared
%% line) so another process can attach/2 and use the handle.
-spec detach(client()) -> {client(), term()}.
detach({beat_client, Ref, _, _, _} = C) ->
    State = erase({beat, Ref}),
    {C, State}.

-spec attach(client(), term()) -> client().
attach({beat_client, Ref, _, _, _} = C, State) ->
    put({beat, Ref}, case State of undefined -> {<<>>, [], none}; S -> S end),
    C.

-spec controlling_process(client(), pid()) -> ok | {error, term()}.
controlling_process({beat_client, _Ref, Mod, Sock, _}, Pid) ->
    Mod:controlling_process(Sock, Pid).
