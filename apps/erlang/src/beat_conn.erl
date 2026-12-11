%% @doc One actor per TCP connection. A gen_server owning one
%% socket (plain gen_tcp or ssl, via the Transport parameter).
%% Line-packet framing, one command per line, one-line replies.
%%
%% CRASH kills exactly this process (exit/1): the socket closes
%% with it, the simple_one_for_one supervisor does NOT restart it
%% (temporary child), and every other connection is unaffected.
-module(beat_conn).
-behaviour(gen_server).

-export([start_link/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-record(state, {socket :: port() | ssl:sslsocket(),
                transport :: gen_tcp | ssl}).

start_link(Socket, Transport) ->
    gen_server:start_link(?MODULE, {Socket, Transport}, []).

init({Socket, Transport}) ->
    {ok, #state{socket = Socket, transport = Transport}}.

handle_call(_Req, _From, S) -> {reply, ok, S}.

%% The acceptor hands the socket over, then casts `go`: only then
%% do we touch socket options (avoids the controlling-process race).
handle_cast(go, #state{socket = Socket, transport = Transport} = S) ->
    ok = setopts(Transport, Socket, [{active, once}]),
    %% Hibernate while waiting for the next line: shrinks the heap
    %% to minimum, which is what makes tens of thousands of mostly
    %% idle connection processes affordable.
    {noreply, S, hibernate};
handle_cast(_Msg, S) -> {noreply, S}.

handle_info({tcp, Socket, Data}, #state{socket = Socket} = S) ->
    handle_line(Data, S);
handle_info({ssl, Socket, Data}, #state{socket = Socket} = S) ->
    handle_line(Data, S);
handle_info({tcp_closed, Socket}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({ssl_closed, Socket}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({tcp_error, Socket, _Reason}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info({ssl_error, Socket, _Reason}, #state{socket = Socket} = S) ->
    {stop, normal, S};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, #state{socket = Socket, transport = Transport}) ->
    catch Transport:close(Socket),
    ok.

%% ------------------------------------------------------------------
%% Protocol
%% ------------------------------------------------------------------

handle_line(Data, #state{socket = Socket, transport = Transport} = S) ->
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
            ok = Transport:send(Socket, <<Reply/binary, "\n">>),
            ok = setopts(Transport, Socket, [{active, once}]),
            {noreply, S, hibernate};
        {error, Msg} ->
            ok = Transport:send(Socket, <<"-ERR ", Msg/binary, "\n">>),
            ok = setopts(Transport, Socket, [{active, once}]),
            {noreply, S, hibernate}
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

parse(<<>>) -> {error, <<"empty command">>};
parse(Line) ->
    Tokens = binary:split(Line, <<" ">>, [global, trim_all]),
    case Tokens of
        [<<"PING">>] -> {reply, <<"+PONG">>};
        [<<"SET">>, Key, Value] -> do_set(Key, Value);
        [<<"GET">>, Key] -> do_get(Key);
        [<<"DEL">>, Key] -> do_del(Key);
        [<<"INCR">>, Key] -> do_incr(Key);
        [<<"ADDSET">>, Key, Member] -> do_addset(Key, Member);
        [<<"HASSET">>, Key, Member] -> do_hasset(Key, Member);
        [<<"CRASH">>] -> {crash};
        [<<"QUIT">>] -> {quit};
        [<<"SET">> | _] -> {error, <<"wrong number of arguments for SET">>};
        [<<"GET">> | _] -> {error, <<"wrong number of arguments for GET">>};
        [<<"DEL">> | _] -> {error, <<"wrong number of arguments for DEL">>};
        [<<"INCR">> | _] -> {error, <<"wrong number of arguments for INCR">>};
        [<<"ADDSET">> | _] -> {error, <<"wrong number of arguments for ADDSET">>};
        [<<"HASSET">> | _] -> {error, <<"wrong number of arguments for HASSET">>};
        [Cmd | _] -> {error, <<"unknown command '", Cmd/binary, "'">>}
    end.

%% Keys/values: single tokens, printable ASCII, max 256 bytes.
valid_token(T) when byte_size(T) >= 1, byte_size(T) =< 256 ->
    valid_bytes(T);
valid_token(_) -> false.

valid_bytes(<<>>) -> true;
valid_bytes(<<B, Rest/binary>>) when B >= 32, B =< 126 ->
    valid_bytes(Rest);
valid_bytes(_) -> false.

check_token(T) ->
    case valid_token(T) of
        true -> ok;
        false -> {error, <<"key/value must be printable ASCII, 1-256 bytes">>}
    end.

do_set(Key, Value) ->
    case check_token(Key) of
        ok ->
            case check_token(Value) of
                ok -> ok = beat_kv:set(Key, Value), {reply, <<"+OK">>};
                E -> E
            end;
        E -> E
    end.

do_get(Key) ->
    case check_token(Key) of
        ok ->
            case beat_kv:get(Key) of
                {ok, Value} -> {reply, <<"$", Value/binary>>};
                not_found -> {reply, <<"$-1">>}
            end;
        E -> E
    end.

do_del(Key) ->
    case check_token(Key) of
        ok ->
            N = beat_kv:del(Key),
            {reply, <<":", (integer_to_binary(N))/binary>>};
        E -> E
    end.

do_incr(Key) ->
    case check_token(Key) of
        ok ->
            N = beat_kv:incr(Key),
            {reply, <<":", (integer_to_binary(N))/binary>>};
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
