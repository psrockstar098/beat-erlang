%% @doc TCP (or TLS) listener + acceptor pool.
%%
%% Listens on 0.0.0.0:<port>, prints exactly
%% "listening on 0.0.0.0:<port>" when ready, and runs a small pool
%% of acceptor processes. Each accepted socket is handed to a
%% beat_conn actor under beat_conn_sup.
%%
%% The acceptor processes are spawn_link'd and the gen_server traps
%% exits: a dead acceptor is replaced in place instead of taking
%% the whole listener down.
-module(beat_acceptor).
-behaviour(gen_server).

-export([start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

%% Ranch-style acceptor pool: enough acceptors that connect
%% bursts never serialise on one process (ranch defaults to 10).
-define(ACCEPTORS, max(10, min(64, erlang:system_info(schedulers_online) * 4))).

-record(state, {listen :: port() | ssl:sslsocket(),
                transport :: gen_tcp | ssl,
                port :: pos_integer(),
                acceptors :: [pid()]}).

start_link(Port, DataDir, Tls) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, {Port, DataDir, Tls}, []).

init({Port, DataDir, Tls}) ->
    process_flag(trap_exit, true),
    Transport = case Tls of true -> ssl; false -> gen_tcp end,
    case listen(Transport, Port, DataDir) of
        {ok, Listen} ->
            io:format("listening on 0.0.0.0:~p~n", [Port]),
            Acceptors = [spawn_link(fun() -> accept_loop(Listen, Transport) end)
                         || _ <- lists:seq(1, ?ACCEPTORS)],
            {ok, #state{listen = Listen, transport = Transport,
                        port = Port, acceptors = Acceptors}};
        {error, Reason} ->
            {stop, {listen_failed, Reason}}
    end.

handle_call(_Req, _From, S) -> {reply, ok, S}.
handle_cast(_Msg, S) -> {noreply, S}.

handle_info({'EXIT', Pid, _Reason}, #state{listen = Listen, transport = Transport,
                                           acceptors = Acc} = S) ->
    case lists:member(Pid, Acc) of
        true ->
            %% Replace a dead acceptor; the listener stays up.
            New = spawn_link(fun() -> accept_loop(Listen, Transport) end),
            {noreply, S#state{acceptors = [New | Acc -- [Pid]]}};
        false ->
            {noreply, S}
    end;
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, #state{listen = Listen, transport = Transport}) ->
    catch Transport:close(Listen),
    ok.

%% ------------------------------------------------------------------
%% Listener
%% ------------------------------------------------------------------

listen(gen_tcp, Port, _DataDir) ->
    gen_tcp:listen(Port, [binary,
                         {packet, line},
                         {active, false},
                         {reuseaddr, true},
                         {backlog, 65535},
                         {buffer, 2048},
                         {nodelay, true}]);
listen(ssl, Port, DataDir) ->
    SSLOpts = beat_tls:ssl_options(DataDir),
    ssl:listen(Port, [binary,
                      {packet, line},
                      {active, false},
                      {reuseaddr, true},
                      {backlog, 65535},
                         {buffer, 2048},
                      {nodelay, true} | SSLOpts]).

%% ------------------------------------------------------------------
%% Accept loop
%% ------------------------------------------------------------------

accept_loop(Listen, gen_tcp) ->
    case gen_tcp:accept(Listen) of
        {ok, Socket} ->
            handoff(Socket, gen_tcp),
            accept_loop(Listen, gen_tcp);
        {error, closed} ->
            exit(normal);
        {error, _Reason} ->
            timer:sleep(100),
            accept_loop(Listen, gen_tcp)
    end;
accept_loop(Listen, ssl) ->
    case ssl:transport_accept(Listen) of
        {ok, Socket} ->
            case ssl:handshake(Socket) of
                {ok, SSLSocket} ->
                    handoff(SSLSocket, ssl);
                {error, _Reason} ->
                    ssl:close(Socket)
            end,
            accept_loop(Listen, ssl);
        {error, closed} ->
            exit(normal);
        {error, _Reason} ->
            timer:sleep(100),
            accept_loop(Listen, ssl)
    end.

handoff(Socket, Transport) ->
    case beat_conn_sup:start_conn(Socket, Transport) of
        {ok, Pid} ->
            ok = Transport:controlling_process(Socket, Pid),
            gen_server:cast(Pid, go);
        {error, _Reason} ->
            catch Transport:close(Socket)
    end.
