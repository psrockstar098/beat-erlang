%% @doc SWIM-lite gossip + anti-entropy replication.
%%
%% Wire messages are Erlang terms (term_to_binary), one per datagram
%% (UDP) or one length-prefixed frame (TCP, {packet, 4}):
%%   {ping, NodeId, Seq, GossipPort} liveness probe
%%   {ack, NodeId, Seq, GossipPort}  probe reply
%%   {join, NodeId, TcpPort, GossipPort}
%%   {members, NodeId, [{NodeId, AddrStr, TcpPort, GossipPort}]}
%%   {kv_op, Op}                    one replicated mutation
%%   {state_req, NodeId, GossipPort} anti-entropy request
%%   {state, NodeId, GossipPort, [Op]} full state dump (anti-entropy)
%%
%% Liveness: ping a random peer every 1s; a missed ack within
%% 500ms marks the peer suspect, 3 consecutive misses mark it dead.
%% Replication: every local mutation is broadcast as {kv_op, Op} to
%% all live/suspect peers immediately; every 5s a random peer gets a
%% state_req so a node that missed messages converges anyway.
%% A joining node gets the full state dump in reply to its join.
%%
%% TRANSPORT: UDP is the primary transport (gossip port =
%% TCP port + 1000, UDP + TCP listeners both bind that number in
%% their own namespaces). At startup we probe UDP by sending a
%% datagram to ourselves: if the send fails (this sandbox VM blocks
%% UDP entirely -- gen_udp:send returns {error, eperm}), the node
%% runs gossip over TCP instead. A peer that is dead over UDP is
%% also tried over TCP. The SWIM semantics are identical on either
%% transport; only the framing differs.
%%
%% Peers are given on the CLI as host:tcp_port; the gossip port is
%% derived as tcp_port + 1000. Ops carry their origin implicitly:
%% a node applies a received op to its KV store (and WAL) but never
%% re-broadcasts it, so there are no replication loops.
-module(beat_gossip).
-behaviour(gen_server).

-export([start_link/3, broadcast/1, members/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(PING_INTERVAL_MS, 1000).
-define(PING_TIMEOUT_MS, 500).
-define(ANTI_ENTROPY_MS, 5000).
-define(SUSPECT_MISSES, 1).
-define(DEAD_MISSES, 3).
-define(GOSSIP_PORT_OFFSET, 1000).
-define(TCP_CONNECT_TIMEOUT_MS, 1000).
%% A dead peer must not block this gen_server: connect attempts
%% back off exponentially (500ms doubling to 10s) instead of
%% paying a 1s connect timeout on EVERY broadcast, and sends on
%% an established conn time out instead of blocking forever.
%% Dropped broadcasts during backoff are covered by anti-entropy.
-define(CONNECT_BACKOFF_MIN_MS, 500).
-define(CONNECT_BACKOFF_MAX_MS, 10000).
-define(TCP_SEND_TIMEOUT_MS, 1000).

-record(peer, {node_id :: binary() | undefined,
               addr :: inet:ip_address(),
               tcp_port :: pos_integer(),
               gossip_port :: pos_integer(),
               status :: alive | suspect | dead,
               missed :: non_neg_integer(),
               last_seen :: integer()}).

-record(state, {sock :: port() | undefined,
                udp_ok :: boolean(),
                tcp_listen :: port() | undefined,
                tcp_acceptor :: pid() | undefined,
                node_id :: binary(),
                tcp_port :: pos_integer(),
                gossip_port :: pos_integer(),
                peers :: #{term() => #peer{}},
                conns :: #{term() => port()},
                %% {Ip, Port} -> {NextTryMonotonicMs, Failures}
                connect_backoff = #{} :: #{term() => {integer(), non_neg_integer()}},
                seq :: non_neg_integer(),
                pending :: #{non_neg_integer() => {term(), reference()}}}).

%% ------------------------------------------------------------------
%% API
%% ------------------------------------------------------------------

start_link(TcpPort, DataDir, Peers) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, {TcpPort, DataDir, Peers}, []).

%% Fire-and-forget broadcast of a mutation op. No-op when gossip
%% is not running (single node, no peers).
broadcast(Op) ->
    %% Peers are never removed once known, so a set-once flag is
    %% exact: with no peers ever seen, skip the cast entirely
    %% instead of queueing every mutation in the gossip mailbox
    %% just to fold over an empty map.
    case persistent_term:get(beat_gossip_has_peers, false) of
        false -> ok;
        true ->
            case whereis(?MODULE) of
                undefined -> ok;
                _Pid -> gen_server:cast(?MODULE, {broadcast, Op})
            end
    end.

note_peers(PeerMap) when map_size(PeerMap) > 0 ->
    persistent_term:put(beat_gossip_has_peers, true);
note_peers(_PeerMap) ->
    ok.

members() -> gen_server:call(?MODULE, members).

%% ------------------------------------------------------------------
%% gen_server
%% ------------------------------------------------------------------

init({TcpPort, DataDir, Peers}) ->
    process_flag(trap_exit, true),
    NodeId = beat_kv:node_id(DataDir),
    GossipPort = TcpPort + ?GOSSIP_PORT_OFFSET,
    %% UDP socket is best-effort: if the port is already taken (or
    %% UDP is unavailable), gossip runs over TCP instead and the
    %% node still starts. A failed UDP bind must never take the
    %% whole node down.
    {Sock, UdpOk} =
        case gen_udp:open(GossipPort, [binary, {active, true}, {reuseaddr, true}]) of
            {ok, UdpSock} ->
                %% Probe UDP: this sandbox VM blocks it outright
                %% (EPERM on send). If the probe fails, gossip runs
                %% over TCP instead.
                Probe = case gen_udp:send(UdpSock, {127, 0, 0, 1},
                                          GossipPort, <<"beat-probe">>) of
                            ok -> true;
                            {error, _} -> false
                        end,
                {UdpSock, Probe};
            {error, _} ->
                {undefined, false}
        end,
    %% A TCP gossip listener always runs (fallback transport, and
    %% the target for peers that are dead over UDP).
    TcpListen = case gen_tcp:listen(GossipPort, [binary, {packet, 4},
                                                 {active, false}, {reuseaddr, true},
                                                 {backlog, 16}]) of
                    {ok, LS} -> LS;
                    {error, _} -> undefined
                end,
    %% NOTE: capture self() BEFORE spawn_link: self() inside the
    %% spawned fun would be the acceptor's own pid, and the readers
    %% would then cast gossip messages at the acceptor instead of
    %% this gen_server (messages silently dropped).
    Server = self(),
    TcpAcceptor = case TcpListen of
                      undefined -> undefined;
                      _ -> spawn_link(fun() -> accept_tcp(TcpListen, Server) end)
                  end,
    PeerMap = lists:foldl(fun({Host, Port}, Acc) ->
                                  case inet:getaddr(Host, inet) of
                                      {ok, Ip} ->
                                          Key = {Ip, Port + ?GOSSIP_PORT_OFFSET},
                                          P = #peer{node_id = undefined, addr = Ip,
                                                    tcp_port = Port,
                                                    gossip_port = Port + ?GOSSIP_PORT_OFFSET,
                                                    status = alive, missed = 0,
                                                    last_seen = erlang:monotonic_time(second)},
                                          maps:put(Key, P, Acc);
                                      {error, _} -> Acc
                                  end
                          end, #{}, Peers),
    note_peers(PeerMap),
    S = #state{sock = Sock, udp_ok = UdpOk, tcp_listen = TcpListen,
               tcp_acceptor = TcpAcceptor, node_id = NodeId, tcp_port = TcpPort,
               gossip_port = GossipPort, peers = PeerMap, conns = #{},
               seq = 0, pending = #{}},
    %% Announce ourselves to every configured peer — deferred out
    %% of init: gossip starts BEFORE the acceptor now, and a dead
    %% peer's connect timeout in init would delay the listener.
    erlang:send_after(0, self(), join_tick),
    erlang:send_after(?PING_INTERVAL_MS, self(), ping_tick),
    erlang:send_after(?ANTI_ENTROPY_MS, self(), anti_entropy_tick),
    {ok, S}.

handle_call(members, _From, S) ->
    {reply, maps:values(S#state.peers), S};
handle_call(_Req, _From, S) -> {reply, ok, S}.

handle_cast({broadcast, Op}, S) ->
    %% Broadcast to every known peer, including dead ones: a
    %% "dead" peer may only be dead over UDP (or may have come back
    %% since), and send_msg routes dead peers over TCP, so skipping
    %% them would silently drop mutations. A truly dead peer is
    %% connect-backoff limited (see connect_and_send), so this
    %% fold never blocks on it for long.
    S2 = lists:foldl(fun(P, Acc) ->
                             {_, Acc2} = send_msg(Acc, P, {kv_op, Op}),
                             Acc2
                     end, S, maps:values(S#state.peers)),
    {noreply, S2};
handle_cast({tcp_msg, Term, PeerIp}, S) ->
    {noreply, handle_tcp_msg(Term, PeerIp, S)};
handle_cast(_Msg, S) -> {noreply, S}.

handle_info(join_tick, S) ->
    S2 = lists:foldl(
           fun(P, Acc) ->
                   {_, Acc2} = send_msg(Acc, P, {join, S#state.node_id,
                                                 S#state.tcp_port,
                                                 S#state.gossip_port}),
                   Acc2
           end, S, maps:values(S#state.peers)),
    {noreply, S2};
handle_info(ping_tick, S) ->
    S2 = maybe_ping(S),
    erlang:send_after(?PING_INTERVAL_MS, self(), ping_tick),
    {noreply, S2};
handle_info(anti_entropy_tick, S) ->
    S2 = maybe_anti_entropy(S),
    erlang:send_after(?ANTI_ENTROPY_MS, self(), anti_entropy_tick),
    {noreply, S2};
handle_info({ping_timeout, Seq}, S) ->
    case maps:take(Seq, S#state.pending) of
        error -> {noreply, S};
        {{Key, _Ref}, Pending2} ->
            S2 = S#state{pending = Pending2},
            {noreply, mark_missed(S2, Key)}
    end;
handle_info({udp, Sock, Ip, Port, Packet}, #state{sock = Sock} = S) ->
    %% A stray non-term datagram must not crash the server.
    case (catch binary_to_term(Packet)) of
        {'EXIT', _} -> {noreply, S};
        Term -> {noreply, handle_datagram(Term, Ip, Port, S)}
    end;
handle_info({'EXIT', Pid, _Reason}, #state{tcp_listen = LS, tcp_acceptor = Pid} = S)
  when LS =/= undefined ->
    %% Restart a dead TCP acceptor; the listener stays up.
    %% (self() must be captured here, not inside the spawned fun.)
    Server = self(),
    New = spawn_link(fun() -> accept_tcp(LS, Server) end),
    {noreply, S#state{tcp_acceptor = New}};
handle_info({'EXIT', _Pid, _Reason}, S) ->
    {noreply, S};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, #state{sock = Sock, tcp_listen = LS, conns = Conns}) ->
    catch gen_udp:close(Sock),
    catch gen_tcp:close(LS),
    maps:foreach(fun(_K, C) -> catch gen_tcp:close(C) end, Conns),
    ok.

%% ------------------------------------------------------------------
%% UDP datagrams
%% ------------------------------------------------------------------

handle_datagram({ping, FromId, Seq, _GossipPort}, Ip, Port, S) ->
    S2 = note_peer(S, FromId, Ip, Port),
    {_, S3} = send_msg_to(S2, Ip, Port, {ack, S2#state.node_id, Seq, S2#state.gossip_port}),
    S3;
handle_datagram({ack, FromId, Seq, _GossipPort}, Ip, Port, S) ->
    S2 = note_peer(S, FromId, Ip, Port),
    ack_received(S2, Seq);
handle_datagram({join, FromId, TcpPort, GossipPort}, Ip, _Port, S) ->
    S2 = note_peer(S, FromId, Ip, GossipPort),
    Members = [{S2#state.node_id, self_addr(), S2#state.tcp_port, S2#state.gossip_port}] ++
              [{P#peer.node_id, inet:ntoa(P#peer.addr), P#peer.tcp_port, P#peer.gossip_port}
               || P <- maps:values(S2#state.peers), P#peer.node_id =/= undefined],
    {_, S3} = send_msg_to(S2, Ip, GossipPort, {members, S2#state.node_id, Members}),
    {_, S4} = send_msg_to(S3, Ip, GossipPort, {state, S3#state.node_id, S3#state.gossip_port, beat_kv:dump()}),
    _ = TcpPort,
    S4;
handle_datagram({members, _FromId, Members}, _Ip, _Port, S) ->
    lists:foldl(fun({NodeId, AddrStr, TcpPort, GossipPort}, Acc) ->
                        %% Never add ourselves as a peer.
                        case NodeId =:= Acc#state.node_id of
                            true -> Acc;
                            false ->
                        case inet:getaddr(AddrStr, inet) of
                            {error, _} -> Acc;
                            {ok, Addr} ->
                                Key = {Addr, GossipPort},
                                %% One entry per node id: if this node
                                %% is already known under another
                                %% address, keep the known-good one
                                %% (see note_peer).
                                Known = [true || {_, P} <- maps:to_list(Acc#state.peers),
                                                P#peer.node_id =:= NodeId],
                                case {maps:find(Key, Acc#state.peers), Known} of
                                    {{ok, _}, _} -> Acc;
                                    {error, [_ | _]} -> Acc;
                                    {error, []} ->
                                        P = #peer{node_id = NodeId, addr = Addr,
                                                  tcp_port = TcpPort, gossip_port = GossipPort,
                                                  status = alive, missed = 0,
                                                  last_seen = erlang:monotonic_time(second)},
                                        note_peers(#{peer => true}),
                                        Acc#state{peers = maps:put(Key, P, Acc#state.peers)}
                                end
                        end
                        end
                end, S, Members);
handle_datagram({kv_op, Op}, _Ip, _Port, S) ->
    ok = beat_kv:apply_remote(Op),
    S;
handle_datagram({state_req, FromId, _GossipPort}, Ip, Port, S) ->
    S2 = note_peer(S, FromId, Ip, Port),
    {_, S3} = send_msg_to(S2, Ip, Port, {state, S2#state.node_id, S2#state.gossip_port, beat_kv:dump()}),
    S3;
handle_datagram({state, _FromId, _GossipPort, Ops}, _Ip, _Port, S) ->
    lists:foreach(fun(Op) -> ok = beat_kv:apply_remote(Op) end, Ops),
    S;
handle_datagram(_Unknown, _Ip, _Port, S) -> S.

%% ------------------------------------------------------------------
%% TCP messages (framed terms forwarded by tcp_reader)
%% PeerIp is the TCP peer's address; the sender's gossip port is
%% known only from join/member messages or the peers map, so
%% liveness updates resolve the peer by NodeId.
%% ------------------------------------------------------------------

handle_tcp_msg({ping, FromId, Seq, GossipPort}, PeerIp, S) ->
    %% The ping carries the sender's gossip port: on TCP the
    %% datagram source port does not exist, so without this the
    %% peer could never be resolved (and no ack would ever flow).
    S2 = note_peer(S, FromId, PeerIp, GossipPort),
    {_, S3} = send_msg_to(S2, PeerIp, GossipPort, {ack, S2#state.node_id, Seq, S2#state.gossip_port}),
    S3;
handle_tcp_msg({ack, FromId, Seq, GossipPort}, PeerIp, S) ->
    S2 = note_peer(S, FromId, PeerIp, GossipPort),
    ack_received(S2, Seq);
handle_tcp_msg({join, FromId, TcpPort, GossipPort}, PeerIp, S) ->
    S2 = note_peer(S, FromId, PeerIp, GossipPort),
    Members = [{S2#state.node_id, self_addr(), S2#state.tcp_port, S2#state.gossip_port}] ++
              [{P#peer.node_id, inet:ntoa(P#peer.addr), P#peer.tcp_port, P#peer.gossip_port}
               || P <- maps:values(S2#state.peers), P#peer.node_id =/= undefined],
    {_, S3} = send_msg_to(S2, PeerIp, GossipPort, {members, S2#state.node_id, Members}),
    {_, S4} = send_msg_to(S3, PeerIp, GossipPort, {state, S3#state.node_id, S3#state.gossip_port, beat_kv:dump()}),
    _ = TcpPort,
    S4;
handle_tcp_msg({members, _FromId, Members}, _PeerIp, S) ->
    handle_datagram({members, undefined, Members}, undefined, undefined, S);
handle_tcp_msg({kv_op, Op}, _PeerIp, S) ->
    ok = beat_kv:apply_remote(Op),
    S;
handle_tcp_msg({state_req, FromId, GossipPort}, PeerIp, S) ->
    S2 = note_peer(S, FromId, PeerIp, GossipPort),
    {_, S3} = send_msg_to(S2, PeerIp, GossipPort, {state, S2#state.node_id, S2#state.gossip_port, beat_kv:dump()}),
    S3;
handle_tcp_msg({state, _FromId, _GossipPort, Ops}, _PeerIp, S) ->
    lists:foreach(fun(Op) -> ok = beat_kv:apply_remote(Op) end, Ops),
    S;
handle_tcp_msg(_Unknown, _PeerIp, S) -> S.

ack_received(S, Seq) ->
    case maps:take(Seq, S#state.pending) of
        error -> S;
        {{Key, Timer}, Pending2} ->
            erlang:cancel_timer(Timer),
            S2 = S#state{pending = Pending2},
            mark_alive(S2, Key)
    end.

%% ------------------------------------------------------------------
%% Membership bookkeeping
%% ------------------------------------------------------------------

%% A datagram/message arrived from Ip:GossipPort. Record or refresh
%% the peer. The sender's TCP port is unknown from a bare ping/ack,
%% so keep whatever we already know (or derive it as gossip-1000).
%%
%% A node is identified by its NodeId. If we already know this node
%% under a different address, KEEP the existing entry and only mark
%% it alive: the existing address is the one we were configured
%% with (--peers) or learned first, i.e. the known-good one, while
%% the new address is only what the node advertises about itself
%% (on this VM that is the sandbox egress address 198.19.0.2,
%% which peers cannot connect to without a policy approval).
%% Replacing the good address with the advertised one silently
%% broke replication and hung connects on an approval card.
note_peer(S, FromId, Ip, GossipPort) ->
    note_peers(#{peer => true}),
    Key = {Ip, GossipPort},
    Now = erlang:monotonic_time(second),
    case maps:find(Key, S#state.peers) of
        {ok, P} ->
            P2 = P#peer{node_id = FromId, status = alive, missed = 0, last_seen = Now},
            S#state{peers = maps:put(Key, P2, S#state.peers)};
        error ->
            case [K || {K, P} <- maps:to_list(S#state.peers),
                       P#peer.node_id =:= FromId] of
                [ExistingKey | _] ->
                    P = maps:get(ExistingKey, S#state.peers),
                    P2 = P#peer{status = alive, missed = 0, last_seen = Now},
                    S#state{peers = maps:put(ExistingKey, P2, S#state.peers)};
                [] ->
                    P = #peer{node_id = FromId, addr = Ip,
                              tcp_port = GossipPort - ?GOSSIP_PORT_OFFSET,
                              gossip_port = GossipPort,
                              status = alive, missed = 0, last_seen = Now},
                    S#state{peers = maps:put(Key, P, S#state.peers)}
            end
    end.

mark_alive(S, Key) ->
    case maps:find(Key, S#state.peers) of
        {ok, P} ->
            P2 = P#peer{status = alive, missed = 0,
                        last_seen = erlang:monotonic_time(second)},
            S#state{peers = maps:put(Key, P2, S#state.peers)};
        error -> S
    end.

mark_missed(S, Key) ->
    case maps:find(Key, S#state.peers) of
        {ok, P} ->
            Missed = P#peer.missed + 1,
            Status = if Missed >= ?DEAD_MISSES -> dead;
                        Missed >= ?SUSPECT_MISSES -> suspect;
                        true -> P#peer.status
                     end,
            P2 = P#peer{missed = Missed, status = Status},
            S#state{peers = maps:put(Key, P2, S#state.peers)};
        error -> S
    end.

maybe_ping(#state{peers = Peers} = S) when map_size(Peers) =:= 0 -> S;
maybe_ping(S) ->
    PeerList = maps:to_list(S#state.peers),
    {Key, P} = lists:nth(rand:uniform(length(PeerList)), PeerList),
    Seq = S#state.seq + 1,
    {_, S2} = send_msg(S, P, {ping, S#state.node_id, Seq, S#state.gossip_port}),
    Timer = erlang:send_after(?PING_TIMEOUT_MS, self(), {ping_timeout, Seq}),
    Pending = maps:put(Seq, {Key, Timer}, S2#state.pending),
    S2#state{seq = Seq, pending = Pending}.

maybe_anti_entropy(#state{peers = Peers} = S) when map_size(Peers) =:= 0 -> S;
maybe_anti_entropy(S) ->
    %% Rotate over ALL peers, not just live ones: a peer marked
    %% dead may have come back (or only be dead over UDP), and the
    %% state_req is routed over TCP for dead peers.
    Targets = maps:to_list(S#state.peers),
    {Key, P} = lists:nth(rand:uniform(length(Targets)), Targets),
    _ = Key,
    {_, S2} = send_msg(S, P, {state_req, S#state.node_id, S#state.gossip_port}),
    S2.

%% ------------------------------------------------------------------
%% Transport: UDP primary, TCP fallback
%% ------------------------------------------------------------------

%% Send to a known peer. Returns {ok | {error, Reason}, NewState}.
%% TCP is used when UDP is unusable on this host, or when the peer
%% is dead over UDP (it may still be reachable over TCP).
send_msg(S, #peer{addr = Ip, gossip_port = Port} = P, Term) ->
    UseTcp = (not S#state.udp_ok) orelse (P#peer.status =:= dead),
    case UseTcp of
        true -> send_tcp(S, Ip, Port, Term);
        false ->
            case gen_udp:send(S#state.sock, Ip, Port, term_to_binary(Term)) of
                ok -> {ok, S};
                {error, _Reason} -> send_tcp(S, Ip, Port, Term)
            end
    end.

%% Send to an address (join/members/state replies). Same rule.
send_msg_to(S, Ip, Port, Term) ->
    case S#state.udp_ok of
        true ->
            case gen_udp:send(S#state.sock, Ip, Port, term_to_binary(Term)) of
                ok -> {ok, S};
                {error, _Reason} -> send_tcp(S, Ip, Port, Term)
            end;
        false ->
            send_tcp(S, Ip, Port, Term)
    end.

send_tcp(S, _Ip, _Port, _Term) when S#state.tcp_listen =:= undefined ->
    {{error, no_tcp_listener}, S};
send_tcp(S, Ip, Port, Term) ->
    Key = {Ip, Port},
    Bin = term_to_binary(Term),
    case maps:find(Key, S#state.conns) of
        {ok, Sock} ->
            case gen_tcp:send(Sock, Bin) of
                ok -> {ok, S};
                {error, _} ->
                    catch gen_tcp:close(Sock),
                    S2 = S#state{conns = maps:remove(Key, S#state.conns)},
                    connect_and_send(S2, Key, Ip, Port, Bin)
            end;
        error ->
            connect_and_send(S, Key, Ip, Port, Bin)
    end.

connect_and_send(S, Key, Ip, Port, Bin) ->
    Now = erlang:monotonic_time(millisecond),
    case maps:find(Key, S#state.connect_backoff) of
        {ok, {NextTry, _Failures}} when Now < NextTry ->
            %% Dead peer, still backing off: drop this message
            %% (anti-entropy converges the peer later) instead of
            %% blocking the gossip server on another connect.
            {{error, connect_backoff}, S};
        _ ->
            Opts = [binary, {packet, 4}, {active, false},
                    {send_timeout, ?TCP_SEND_TIMEOUT_MS},
                    {send_timeout_close, true}],
            case gen_tcp:connect(Ip, Port, Opts, ?TCP_CONNECT_TIMEOUT_MS) of
                {ok, Sock} ->
                    S1 = S#state{connect_backoff =
                                     maps:remove(Key, S#state.connect_backoff)},
                    case gen_tcp:send(Sock, Bin) of
                        ok -> {ok, S1#state{conns = maps:put(Key, Sock, S1#state.conns)}};
                        {error, Reason} ->
                            catch gen_tcp:close(Sock),
                            {{error, Reason}, note_connect_failure(S1, Key)}
                    end;
                {error, Reason} ->
                    {{error, Reason}, note_connect_failure(S, Key)}
            end
    end.

note_connect_failure(S, Key) ->
    Failures = case maps:find(Key, S#state.connect_backoff) of
                   {ok, {_NextTry, F}} -> F + 1;
                   error -> 1
               end,
    Backoff = min(?CONNECT_BACKOFF_MAX_MS,
                  ?CONNECT_BACKOFF_MIN_MS bsl min(Failures - 1, 5)),
    NextTry = erlang:monotonic_time(millisecond) + Backoff,
    S#state{connect_backoff =
                maps:put(Key, {NextTry, Failures}, S#state.connect_backoff)}.

%% ------------------------------------------------------------------
%% TCP gossip listener
%% ------------------------------------------------------------------

accept_tcp(Listen, Server) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Reader = spawn(fun() -> tcp_reader(Sock, Server) end),
            _ = gen_tcp:controlling_process(Sock, Reader),
            accept_tcp(Listen, Server);
        {error, closed} ->
            exit(normal);
        {error, _} ->
            timer:sleep(100),
            accept_tcp(Listen, Server)
    end.

%% Resolve the peer address ONCE: peername per message could
%% crash the reader ({error, einval} after the peer closed) and
%% was pointless work on every frame.
tcp_reader(Sock, Server) ->
    case inet:peername(Sock) of
        {ok, {PeerIp, _}} -> tcp_reader_loop(Sock, Server, PeerIp);
        {error, _} -> catch gen_tcp:close(Sock), ok
    end.

tcp_reader_loop(Sock, Server, PeerIp) ->
    case gen_tcp:recv(Sock, 0) of
        {ok, Bin} ->
            case (catch binary_to_term(Bin)) of
                {'EXIT', _} -> ok;
                Term -> gen_server:cast(Server, {tcp_msg, Term, PeerIp})
            end,
            tcp_reader_loop(Sock, Server, PeerIp);
        _ ->
            catch gen_tcp:close(Sock),
            ok
    end.

%% Our own address as other nodes should reach us: first
%% non-loopback IPv4 interface, falling back to 127.0.0.1.
self_addr() ->
    case inet:getifaddrs() of
        {ok, Ifs} ->
            Addrs = [Addr || {_Name, Opts} <- Ifs,
                             {addr, Addr} <- Opts,
                             tuple_size(Addr) =:= 4,
                             Addr =/= {127, 0, 0, 1}],
            case Addrs of
                [First | _] -> inet:ntoa(First);
                [] -> "127.0.0.1"
            end;
        {error, _} -> "127.0.0.1"
    end.
