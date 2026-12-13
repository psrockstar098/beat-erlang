%% @doc SWIM-lite gossip + anti-entropy replication.
%%
%% Wire messages are Erlang terms (term_to_binary), one per datagram
%% (UDP) or one length-prefixed frame (TCP, {packet, 4}):
%%   {ping, NodeId, Seq, GossipPort} liveness probe
%%   {ack, NodeId, Seq, GossipPort}  probe reply
%%   {join, NodeId, TcpPort, GossipPort}
%%   {members, NodeId, GossipPort,
%%             [{NodeId, AddrStr, TcpPort, GossipPort}]}
%%   {kv_op, NodeId, GossipPort, Op} one replicated mutation
%%   {state_req, NodeId, GossipPort} anti-entropy request
%%   {state, NodeId, GossipPort, [Op]} state dump chunk
%%   {pub, OriginId, SenderId, SenderGossipPort, Seq, Channel, Msg}
%%     cross-node PUBLISH forward (at-most-once per node via
%%     a bounded {OriginId, Seq} dedupe ring; forwarded to
%%     every peer, dedupe stops loops)
%%   {subs, NodeId, GossipPort, [Channel]}
%%     exact-subscription channel announcement for CHANNELS
%%     (every 5s; receivers expire it after 15s)
%%     (anti-entropy / join; a full dump is sent as several
%%     chunks so one frame stays small)
%%
%% Every message carries the sender's NodeId + gossip port so the
%% receiver can check it against the configured/known peer set
%% before acting (see docs/security-erlang.md). Terms are decoded
%% with binary_to_term(..., [safe]) and every field/op is
%% schema-validated; malformed messages are dropped, never crash
%% this server. There is NO cryptographic peer authentication:
%% gossip requires a trusted network.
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
%% derived as tcp_port + 1000. The gossip sockets bind ONLY when
%% peers are configured or --gossip is given; with configured
%% peers and no --gossip, messages from unknown senders are
%% dropped (no unauthenticated state dump or write). --gossip
%% additionally allows join-based formation from unknown peers.
%% Ops carry their origin implicitly:
%% a node applies a received op to its KV store (and WAL) but never
%% re-broadcasts it, so there are no replication loops.
-module(beat_gossip).
-behaviour(gen_server).

-export([start_link/3, start_link/4, broadcast/1, members/0,
         publish_forward/2]).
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
%% Hardening caps (cheap, off the client serving path): one gossip
%% TCP frame, peer-set size, ops per state chunk, members per
%% message, and how long a gossip TCP reader waits for a frame.
-define(MAX_FRAME_BYTES, 2162688).
-define(MAX_PEERS, 128).
-define(MAX_STATE_OPS, 8192).
-define(STATE_CHUNK_BYTES, 49152).
-define(TCP_RECV_TIMEOUT_MS, 60000).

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
                pub_seq = 0 :: non_neg_integer(),
                %% {OriginId, Seq} -> true, FIFO-evicted ring
                pub_seen = #{} :: map(),
                pub_seen_q = queue:new() :: queue:queue(),
                pending :: #{non_neg_integer() => {term(), reference()}},
                %% sockets bound (peers configured or --gossip)
                enabled = false :: boolean(),
                %% --gossip: accept join/formation from unknown peers
                open_join = false :: boolean()}).

%% ------------------------------------------------------------------
%% API
%% ------------------------------------------------------------------

start_link(TcpPort, DataDir, Peers) ->
    start_link(TcpPort, DataDir, Peers, false).

start_link(TcpPort, DataDir, Peers, GossipFlag) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE,
                          {TcpPort, DataDir, Peers, GossipFlag}, []).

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

%% Forward a local PUBLISH to peers (beat_pubsub hook).
%% No-op with no peers / gossip down.
publish_forward(Channel, Msg) ->
    case persistent_term:get(beat_gossip_has_peers, false) of
        false -> ok;
        true ->
            case whereis(?MODULE) of
                undefined -> ok;
                _Pid -> gen_server:cast(?MODULE,
                                        {publish_forward, Channel, Msg})
            end
    end.

%% ------------------------------------------------------------------
%% gen_server
%% ------------------------------------------------------------------

init({TcpPort, DataDir, Peers, GossipFlag}) ->
    process_flag(trap_exit, true),
    NodeId = beat_kv:node_id(DataDir),
    GossipPort = TcpPort + ?GOSSIP_PORT_OFFSET,
    %% No peers and no --gossip: bind NOTHING. A standalone node
    %% must not expose an unauthenticated gossip port that dumps
    %% or accepts state. This process still runs so broadcast/1
    %% and members/0 keep working (both no-ops when disabled).
    Enabled = Peers =/= [] orelse GossipFlag,
    OpenJoin = GossipFlag,
    %% UDP socket is best-effort: if the port is already taken (or
    %% UDP is unavailable), gossip runs over TCP instead and the
    %% node still starts. A failed UDP bind must never take the
    %% whole node down.
    {Sock, UdpOk} =
        case Enabled andalso
             gen_udp:open(GossipPort, [binary, {active, true}, {reuseaddr, true}]) of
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
            _ ->
                {undefined, false}
        end,
    %% A TCP gossip listener always runs (fallback transport, and
    %% the target for peers that are dead over UDP).
    TcpListen = case Enabled andalso
                     gen_tcp:listen(GossipPort, [binary, {packet, 4},
                                                 {packet_size, ?MAX_FRAME_BYTES},
                                                 {active, false}, {reuseaddr, true},
                                                 {backlog, 16}]) of
                    {ok, LS} -> LS;
                    _ -> undefined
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
    PeerMap = lists:foldl(fun({Host, Port}, Acc)
                                when is_integer(Port), Port >= 1,
                                     Port + ?GOSSIP_PORT_OFFSET =< 65535,
                                     map_size(Acc) < ?MAX_PEERS ->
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
                                  end;
                             (_BadPeer, Acc) -> Acc
                          end, #{}, Peers),
    note_peers(PeerMap),
    S = #state{sock = Sock, udp_ok = UdpOk, tcp_listen = TcpListen,
               tcp_acceptor = TcpAcceptor, node_id = NodeId, tcp_port = TcpPort,
               gossip_port = GossipPort, peers = PeerMap, conns = #{},
               seq = 0, pending = #{},
               enabled = Enabled, open_join = OpenJoin},
    %% Announce ourselves to every configured peer — deferred out
    %% of init: gossip starts BEFORE the acceptor now, and a dead
    %% peer's connect timeout in init would delay the listener.
    erlang:send_after(0, self(), join_tick),
    erlang:send_after(?PING_INTERVAL_MS, self(), ping_tick),
    erlang:send_after(?ANTI_ENTROPY_MS, self(), anti_entropy_tick),
    erlang:send_after(?ANTI_ENTROPY_MS, self(), subs_tick),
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
                             {_, Acc2} = send_msg(Acc, P, {kv_op, S#state.node_id,
                                                 S#state.gossip_port, Op}),
                             Acc2
                     end, S, maps:values(S#state.peers)),
    {noreply, S2};
handle_cast({publish_forward, Channel, Msg}, S) ->
    Seq = S#state.pub_seq + 1,
    S1 = mark_pub_seen(S#state{pub_seq = Seq}, S#state.node_id, Seq),
    Term = {pub, S#state.node_id, S#state.node_id,
            S#state.gossip_port, Seq, Channel, Msg},
    S2 = lists:foldl(fun(P, Acc) ->
                             {_, Acc2} = send_msg(Acc, P, Term),
                             Acc2
                     end, S1, maps:values(S1#state.peers)),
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
    erlang:send_after(?ANTI_ENTROPY_MS, self(), subs_tick),
    {noreply, S2};
handle_info(subs_tick, S) ->
    S2 = case maps:size(S#state.peers) of
             0 -> S;
             _ ->
                 Channels = lists:sublist(beat_pubsub:local_channels(),
                                          4096),
                 Term = {subs, S#state.node_id, S#state.gossip_port,
                         Channels},
                 lists:foldl(fun(P, Acc) ->
                                     {_, Acc2} = send_msg(Acc, P, Term),
                                     Acc2
                             end, S, maps:values(S#state.peers))
         end,
    erlang:send_after(?ANTI_ENTROPY_MS, self(), subs_tick),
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
    %% [safe]: no new atoms, no funs/pids/refs from the wire.
    %% Every atom in a legit message already exists in this
    %% loaded module (or beat_kv, loaded before gossip starts).
    case (catch binary_to_term(Packet, [safe])) of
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

%% Every clause validates the message shape AND the sender
%% (authorized/4) before acting. Anything else falls through to
%% the catch-all and is dropped: a malformed or unauthenticated
%% message must never crash gossip, a shard, or the coordinator,
%% and must never trigger a state dump or a write.

handle_datagram({ping, FromId, Seq, GossipPort}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_seq(Seq)
         andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true ->
            S2 = note_peer(S, FromId, Ip, GossipPort),
            {_, S3} = send_msg_to(S2, Ip, Port,
                                  {ack, S2#state.node_id, Seq,
                                   S2#state.gossip_port}),
            S3;
        false -> S
    end;
handle_datagram({ack, FromId, Seq, GossipPort}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_seq(Seq)
         andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> ack_received(note_peer(S, FromId, Ip, GossipPort), Seq);
        false -> S
    end;
handle_datagram({join, FromId, TcpPort, GossipPort}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_port(TcpPort)
         andalso GossipPort =:= TcpPort + ?GOSSIP_PORT_OFFSET
         andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> handle_join(S, FromId, Ip, GossipPort);
        false -> S
    end;
handle_datagram({members, FromId, GossipPort, Members}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> apply_members(S, Members);
        false -> S
    end;
handle_datagram({kv_op, FromId, GossipPort, Op}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> apply_op(S, Op);
        false -> S
    end;
handle_datagram({state_req, FromId, GossipPort}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true ->
            S2 = note_peer(S, FromId, Ip, GossipPort),
            send_state(S2, Ip, GossipPort);
        false -> S
    end;
handle_datagram({state, FromId, GossipPort, Ops}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> apply_state(S, Ops);
        false -> S
    end;
handle_datagram({pub, OriginId, FromId, GossipPort, Seq, Channel, Msg},
                Ip, Port, S) ->
    case valid_sender(FromId, GossipPort)
         andalso beat_kv:valid_node_id(OriginId)
         andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> handle_pub(S, OriginId, Seq, Channel, Msg);
        false -> S
    end;
handle_datagram({subs, FromId, GossipPort, Channels}, Ip, Port, S) ->
    case valid_sender(FromId, GossipPort) andalso Port =:= GossipPort
         andalso authorized(S, Ip, GossipPort, FromId) of
        true -> handle_subs(S, FromId, Channels);
        false -> S
    end;
handle_datagram(_Unknown, _Ip, _Port, S) -> S.

%% ------------------------------------------------------------------
%% TCP messages (framed terms forwarded by tcp_reader)
%% PeerIp is the TCP peer's address; the sender's gossip port is
%% carried in every message and checked against the known peer
%% set exactly as on UDP (the TCP source port is ephemeral).
%% ------------------------------------------------------------------

handle_tcp_msg({ping, FromId, Seq, GossipPort}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_seq(Seq)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true ->
            S2 = note_peer(S, FromId, PeerIp, GossipPort),
            {_, S3} = send_msg_to(S2, PeerIp, GossipPort,
                                  {ack, S2#state.node_id, Seq,
                                   S2#state.gossip_port}),
            S3;
        false -> S
    end;
handle_tcp_msg({ack, FromId, Seq, GossipPort}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_seq(Seq)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> ack_received(note_peer(S, FromId, PeerIp, GossipPort), Seq);
        false -> S
    end;
handle_tcp_msg({join, FromId, TcpPort, GossipPort}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort) andalso valid_port(TcpPort)
         andalso GossipPort =:= TcpPort + ?GOSSIP_PORT_OFFSET
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> handle_join(S, FromId, PeerIp, GossipPort);
        false -> S
    end;
handle_tcp_msg({members, FromId, GossipPort, Members}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> apply_members(S, Members);
        false -> S
    end;
handle_tcp_msg({kv_op, FromId, GossipPort, Op}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> apply_op(S, Op);
        false -> S
    end;
handle_tcp_msg({state_req, FromId, GossipPort}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true ->
            S2 = note_peer(S, FromId, PeerIp, GossipPort),
            send_state(S2, PeerIp, GossipPort);
        false -> S
    end;
handle_tcp_msg({state, FromId, GossipPort, Ops}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> apply_state(S, Ops);
        false -> S
    end;
handle_tcp_msg({pub, OriginId, FromId, GossipPort, Seq, Channel, Msg},
               PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso beat_kv:valid_node_id(OriginId)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> handle_pub(S, OriginId, Seq, Channel, Msg);
        false -> S
    end;
handle_tcp_msg({subs, FromId, GossipPort, Channels}, PeerIp, S) ->
    case valid_sender(FromId, GossipPort)
         andalso authorized(S, PeerIp, GossipPort, FromId) of
        true -> handle_subs(S, FromId, Channels);
        false -> S
    end;
handle_tcp_msg(_Unknown, _PeerIp, S) -> S.

%% Cross-node publish: dedupe {Origin, Seq}, deliver locally,
%% forward verbatim to every peer (dedupe stops loops,
%% origin included). At-most-once, no persistence.
handle_pub(S, OriginId, Seq, Channel, Msg) ->
    case valid_seq(Seq) andalso beat_kv:valid_token(Channel)
         andalso is_binary(Msg) andalso byte_size(Msg) =< 49152 of
        false -> S;
        true ->
            case maps:is_key({OriginId, Seq}, S#state.pub_seen) of
                true -> S;
                false ->
                    S1 = mark_pub_seen(S, OriginId, Seq),
                    _ = beat_pubsub:publish_local(Channel, Msg),
                    Term = {pub, OriginId, S#state.node_id,
                            S#state.gossip_port, Seq, Channel, Msg},
                    lists:foldl(
                      fun(P, Acc) ->
                              {_, Acc2} = send_msg(Acc, P, Term),
                              Acc2
                      end, S1, maps:values(S1#state.peers))
            end
    end.

%% Bounded dedupe ring: FIFO eviction past 4096 entries.
mark_pub_seen(S, OriginId, Seq) ->
    Key = {OriginId, Seq},
    case maps:is_key(Key, S#state.pub_seen) of
        true -> S;
        false ->
            Seen = maps:put(Key, true, S#state.pub_seen),
            Q = queue:in(Key, S#state.pub_seen_q),
            case maps:size(Seen) > 4096 of
                false -> S#state{pub_seen = Seen, pub_seen_q = Q};
                true ->
                    {{value, Old}, Q2} = queue:out(Q),
                    S#state{pub_seen = maps:remove(Old, Seen),
                            pub_seen_q = Q2}
            end
    end.

handle_subs(S, FromId, Channels) ->
    case valid_channels(Channels, 4096) of
        true ->
            beat_pubsub:announce_remote(FromId, Channels),
            S;
        false -> S
    end.

valid_channels([], _Left) -> true;
valid_channels([C | Rest], Left) when Left > 0 ->
    beat_kv:valid_token(C) andalso valid_channels(Rest, Left - 1);
valid_channels(_Other, _Left) -> false.

%% ------------------------------------------------------------------
%% Message validation + sender authorization
%% ------------------------------------------------------------------

valid_sender(FromId, GossipPort) ->
    beat_kv:valid_node_id(FromId) andalso valid_port(GossipPort).

valid_port(P) -> is_integer(P) andalso P >= 1 andalso P =< 65535.

valid_seq(Seq) ->
    is_integer(Seq) andalso Seq >= 0
        andalso Seq =< 9223372036854775807.

%% Strict mode (configured peers, no --gossip): the sender must
%% be a configured/known peer at exactly this address+port, and
%% if that peer's node id is already bound it must match.
%% Open-join mode (--gossip): any well-formed sender may join;
%% that is a deliberate trusted-network formation mode.
authorized(#state{open_join = true}, _Ip, _GossipPort, _FromId) ->
    true;
authorized(S, Ip, GossipPort, FromId) ->
    case maps:find({Ip, GossipPort}, S#state.peers) of
        {ok, #peer{node_id = undefined}} -> true;
        {ok, #peer{node_id = FromId}} -> true;
        _ -> false
    end.

handle_join(S, FromId, Ip, GossipPort) ->
    S2 = note_peer(S, FromId, Ip, GossipPort),
    Members = [{S2#state.node_id, self_addr(), S2#state.tcp_port,
                S2#state.gossip_port}] ++
              [{P#peer.node_id, inet:ntoa(P#peer.addr), P#peer.tcp_port,
                P#peer.gossip_port}
               || P <- maps:values(S2#state.peers),
                  P#peer.node_id =/= undefined],
    {_, S3} = send_msg_to(S2, Ip, GossipPort,
                          {members, S2#state.node_id,
                           S2#state.gossip_port, Members}),
    send_state(S3, Ip, GossipPort).

%% Send the full dump as bounded chunks: one frame/datagram
%% stays under the TCP packet_size cap (and usually one UDP
%% datagram) no matter how large the store grows.
send_state(S, Ip, GossipPort) ->
    Chunks = chunk_ops(beat_kv:dump()),
    lists:foldl(
      fun(Chunk, Acc) ->
              {_, Acc2} = send_msg_to(Acc, Ip, GossipPort,
                                      {state, Acc#state.node_id,
                                       Acc#state.gossip_port, Chunk}),
              Acc2
      end, S, Chunks).

chunk_ops([]) -> [[]];
chunk_ops(Ops) -> chunk_ops(Ops, [], 0, []).

chunk_ops([], [], _Bytes, Acc) ->
    lists:reverse(Acc);
chunk_ops([], Chunk, _Bytes, Acc) ->
    lists:reverse([lists:reverse(Chunk) | Acc]);
chunk_ops([Op | Rest], Chunk, Bytes, Acc) ->
    Size = byte_size(term_to_binary(Op)),
    case Chunk =/= [] andalso Bytes + Size > ?STATE_CHUNK_BYTES of
        true ->
            chunk_ops(Rest, [Op], Size,
                      [lists:reverse(Chunk) | Acc]);
        false ->
            chunk_ops(Rest, [Op | Chunk], Bytes + Size, Acc)
    end.

apply_op(S, Op) ->
    case beat_kv:valid_op(Op) of
        true ->
            %% Never let a shard/coordinator hiccup crash gossip.
            _ = (catch beat_kv:apply_remote(Op)),
            S;
        false -> S
    end.

apply_state(S, Ops) ->
    case valid_ops(Ops, ?MAX_STATE_OPS) of
        true ->
            lists:foreach(fun(Op) -> _ = apply_op(S, Op) end, Ops),
            S;
        false -> S
    end.

%% Proper list, bounded length; each op is schema-checked again
%% in apply_op/2 (invalid ops are skipped, valid ones applied).
valid_ops([], _Left) -> true;
valid_ops([_Op | Rest], Left) when Left > 0 ->
    valid_ops(Rest, Left - 1);
valid_ops(_Other, _Left) -> false.

%% Members learned from an authorized peer. Each entry is
%% validated (node id, IP-literal address -- no DNS lookups on
%% attacker input, port ranges, gossip = tcp + 1000) and the
%% peer set is capped; invalid entries are skipped.
apply_members(S, Members) ->
    case valid_members_list(Members, ?MAX_PEERS) of
        false -> S;
        true ->
            lists:foldl(fun apply_member/2, S, Members)
    end.

valid_members_list([], _Left) -> true;
valid_members_list([_M | Rest], Left) when Left > 0 ->
    valid_members_list(Rest, Left - 1);
valid_members_list(_Other, _Left) -> false.

apply_member({NodeId, AddrStr, TcpPort, GossipPort}, S) ->
    case NodeId =/= S#state.node_id
         andalso beat_kv:valid_node_id(NodeId)
         andalso valid_port(TcpPort) andalso valid_port(GossipPort)
         andalso GossipPort =:= TcpPort + ?GOSSIP_PORT_OFFSET
         andalso map_size(S#state.peers) < ?MAX_PEERS of
        false -> S;
        true ->
            case parse_addr(AddrStr) of
                error -> S;
                {ok, Addr} ->
                    Key = {Addr, GossipPort},
                    Known = [true || {_, P} <- maps:to_list(S#state.peers),
                                     P#peer.node_id =:= NodeId],
                    case {maps:find(Key, S#state.peers), Known} of
                        {{ok, _}, _} -> S;
                        {error, [_ | _]} -> S;
                        {error, []} ->
                            P = #peer{node_id = NodeId, addr = Addr,
                                      tcp_port = TcpPort,
                                      gossip_port = GossipPort,
                                      status = alive, missed = 0,
                                      last_seen = erlang:monotonic_time(second)},
                            note_peers(#{peer => true}),
                            S#state{peers = maps:put(Key, P, S#state.peers)}
                    end
            end
    end;
apply_member(_BadEntry, S) -> S.

%% IPv4 literal only, as produced by inet:ntoa/1. A hostname
%% here would make the gossip server do attacker-chosen DNS.
parse_addr(AddrStr) ->
    case valid_addr_str(AddrStr, 15) of
        true ->
            case inet:parse_address(AddrStr) of
                {ok, {_, _, _, _} = Addr} -> {ok, Addr};
                _ -> error
            end;
        false -> error
    end.

%% Bounded proper-string check (an improper list from the wire
%% must not crash length/1 or lists:all/2 here).
valid_addr_str([], _Left) -> true;
valid_addr_str([C | Rest], Left) when Left > 0,
                                      ((C >= $0 andalso C =< $9)
                                       orelse C =:= $.) ->
    valid_addr_str(Rest, Left - 1);
valid_addr_str(_Other, _Left) -> false.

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
                [] when S#state.open_join,
                        map_size(S#state.peers) < ?MAX_PEERS ->
                    %% Open-join formation only: strict mode adds
                    %% peers solely from --peers / members lists,
                    %% never from a bare sender. (authorized/4 has
                    %% already dropped unknown strict senders.)
                    note_peers(#{peer => true}),
                    P = #peer{node_id = FromId, addr = Ip,
                              tcp_port = GossipPort - ?GOSSIP_PORT_OFFSET,
                              gossip_port = GossipPort,
                              status = alive, missed = 0, last_seen = Now},
                    S#state{peers = maps:put(Key, P, S#state.peers)};
                [] ->
                    S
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
    %% Binary values can exceed a datagram: large terms ride
    %% TCP instead of truncating/failing over UDP.
    UseTcp = (not S#state.udp_ok) orelse (P#peer.status =:= dead)
        orelse byte_size(term_to_binary(Term)) > 60000,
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
    case S#state.udp_ok
         andalso byte_size(term_to_binary(Term)) =< 60000 of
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
            Opts = [binary, {packet, 4},
                    {packet_size, ?MAX_FRAME_BYTES}, {active, false},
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
    %% Bounded wait per frame: a peer that connects and stalls
    %% (or trickles a partial frame) cannot hold this reader --
    %% and its socket -- forever. A timed-out conn is closed;
    %% the sender reconnects on its next send if it is real.
    case gen_tcp:recv(Sock, 0, ?TCP_RECV_TIMEOUT_MS) of
        {ok, Bin} ->
            case (catch binary_to_term(Bin, [safe])) of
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
