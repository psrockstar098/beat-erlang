%% @doc TCP (or TLS) listener + acceptor pool.
%%
%% Listens on 0.0.0.0:<port>, prints exactly
%% "listening on 0.0.0.0:<port>" when ready, and runs a pool of
%% acceptor processes. Each accepted socket is handed to a
%% beat_conn actor under beat_conn_sup.
%%
%% The acceptor processes are spawn_link'd and the gen_server traps
%% exits: a dead acceptor is replaced in place (same index)
%% instead of taking the whole listener down.
%%
%% Pool size: every handoff is a synchronous supervisor
%% start_child, so an acceptor is NOT parked in accept() while it
%% hands off. With only ~16 acceptors a connect burst can leave
%% zero processes accepting, the listen queue fills, SYNs drop and
%% clients time out on retransmit backoff (seen in CI). 64
%% acceptors, each pinned to its own conn-supervisor shard by
%% index, keep the queue draining through the burst. Idle
%% acceptors cost one blocked process each — nothing.
%%
%% TLS: acceptors do transport_accept only. The ssl handshake
%% runs in the connection actor with a timeout, so stalled
%% clients cannot deadlock the listener.
-module(beat_acceptor).
-behaviour(gen_server).

-export([start_link/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(ACCEPTORS, 64).
%% Longest legal line is ~4.4k ("PUBLISH " + 256 + " " + 4096);
%% the protocol cap is 8192 excluding the terminator.
%% packet_size alone does not bound line packets (the driver
%% chunks instead); beat_conn enforces the cap. The buffer must
%% hold a whole legal line so beat_conn can tell a complete line
%% from an over-long chunk: 16384 covers the 8192 cap + CRLF.
-define(PACKET_SIZE, 16384).
-define(BUFFER_SIZE, 16384).

-record(state, {listen :: port() | ssl:sslsocket(),
                transport :: gen_tcp | ssl,
                ssl_opts :: list() | undefined,
                port :: pos_integer(),
                acceptors :: [{pid(), pos_integer()}]}).

start_link(Port, DataDir, Tls) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, {Port, DataDir, Tls}, []).

init({Port, DataDir, Tls}) ->
    process_flag(trap_exit, true),
    Transport = case Tls of true -> ssl; false -> gen_tcp end,
    SslOpts = case Tls of
                  true -> beat_tls:ssl_options(DataDir);
                  false -> undefined
              end,
    case listen(Transport, Port, SslOpts) of
        {ok, Listen} ->
            io:format("listening on 0.0.0.0:~p~n", [Port]),
            Acceptors = [{spawn_acceptor(Listen, Transport, SslOpts, I), I}
                         || I <- lists:seq(1, ?ACCEPTORS)],
            {ok, #state{listen = Listen, transport = Transport,
                        ssl_opts = SslOpts, port = Port,
                        acceptors = Acceptors}};
        {error, Reason} ->
            {stop, {listen_failed, Reason}}
    end.

spawn_acceptor(Listen, Transport, SslOpts, Idx) ->
    spawn_link(fun() -> accept_loop(Listen, Transport, SslOpts, Idx) end).

handle_call(_Req, _From, S) -> {reply, ok, S}.
handle_cast(_Msg, S) -> {noreply, S}.

handle_info({'EXIT', Pid, _Reason},
            #state{listen = Listen, transport = Transport,
                   ssl_opts = SslOpts, acceptors = Acc} = S) ->
    case lists:keyfind(Pid, 1, Acc) of
        {Pid, Idx} ->
            %% Replace a dead acceptor; the listener stays up.
            New = spawn_acceptor(Listen, Transport, SslOpts, Idx),
            {noreply, S#state{acceptors = [{New, Idx} | lists:keydelete(Pid, 1, Acc)]}};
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

listen(gen_tcp, Port, _SslOpts) ->
    gen_tcp:listen(Port, [binary,
                         {packet, line},
                         {packet_size, ?PACKET_SIZE},
                         {active, false},
                         {reuseaddr, true},
                         {backlog, 65535},
                         {buffer, ?BUFFER_SIZE},
                         {nodelay, true}]);
listen(ssl, Port, SslOpts) ->
    ssl:listen(Port, [binary,
                      {packet, line},
                      {packet_size, ?PACKET_SIZE},
                      {active, false},
                      {reuseaddr, true},
                      {backlog, 65535},
                      {buffer, ?BUFFER_SIZE},
                      {nodelay, true} | SslOpts]).

%% ------------------------------------------------------------------
%% Accept loop
%% ------------------------------------------------------------------

accept_loop(Listen, gen_tcp, _SslOpts, Idx) ->
    case gen_tcp:accept(Listen) of
        {ok, Socket} ->
            handoff(Socket, gen_tcp, Idx),
            accept_loop(Listen, gen_tcp, undefined, Idx);
        {error, closed} ->
            exit(normal);
        {error, _Reason} ->
            timer:sleep(100),
            accept_loop(Listen, gen_tcp, undefined, Idx)
    end;
accept_loop(Listen, ssl, SslOpts, Idx) ->
    case ssl:transport_accept(Listen) of
        {ok, Socket} ->
            %% Handshake happens in beat_conn (with timeout), not
            %% here: a stalled client must not park an acceptor.
            handoff(Socket, {ssl, SslOpts}, Idx),
            accept_loop(Listen, ssl, SslOpts, Idx);
        {error, closed} ->
            exit(normal);
        {error, _Reason} ->
            timer:sleep(100),
            accept_loop(Listen, ssl, SslOpts, Idx)
    end.

handoff(Socket, Transport, Idx) ->
    case beat_conn_sup:start_conn(Socket, Transport, Idx) of
        {ok, Pid} ->
            %% transport_accept returns an sslsocket even before
            %% the handshake, so ownership/close go through ssl:
            %% for TLS, gen_tcp: for plain.
            Ctrl = case Transport of
                       gen_tcp -> gen_tcp;
                       {ssl, _} -> ssl
                   end,
            case Ctrl:controlling_process(Socket, Pid) of
                ok ->
                    gen_server:cast(Pid, go);
                {error, _Reason} ->
                    %% Conn died or socket already gone: clean up
                    %% both sides, never crash the acceptor.
                    catch Ctrl:close(Socket),
                    exit(Pid, shutdown)
            end;
        {error, _Reason} ->
            Ctrl = case Transport of
                       gen_tcp -> gen_tcp;
                       {ssl, _} -> ssl
                   end,
            catch Ctrl:close(Socket)
    end.
