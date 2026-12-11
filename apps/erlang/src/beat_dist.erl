%% @doc Distributed Erlang support (node naming + peer connect).
%%
%% When --node is given, this node starts as a named node and pings
%% each --dist-peer node (repeatable). Gossip replication does NOT
%% depend on this: KV replication travels over the UDP gossip
%% channel (beat_gossip). Distribution exists so operators can use
%% the standard Erlang tooling (observer, rpc, net_adm) against the
%% cluster and so the two-node distributed setup can be proven.
%%
%% Two-node distributed cluster (localhost, short names):
%%   terminal 1: ./run.sh --port 5555 --data-dir ./data-a \
%%                   --node beat1 --peers 127.0.0.1:5556
%%   terminal 2: ./run.sh --port 5556 --data-dir ./data-b \
%%                   --node beat2 --dist-peer beat1@localhost \
%%                   --peers 127.0.0.1:5555
%% Then from either node (or a third shell):
%%   erl -sname probe -eval 'io:format("~p~n", \
%%     [net_adm:ping(beat1@localhost)]), halt().'
%%   %% -> pong
%% Long names (multi-host): pass --node beat1@host.example.com and
%% --dist-peer beat2@other.example.com; the node is then started
%% with longnames. epmd must be reachable between the hosts
%% (port 4369) and the Erlang distribution ports must be open.
%%
%% QUIC: NOT implemented. Erlang's quicer NIF is not available in
%% this environment (no rebar3, no prebuilt quicer), so there is no
%% QUIC transport here. Documented as planned, not present.
-module(beat_dist).
-export([start/2, ping_peers/1]).

%% NodeName: undefined (no distribution), an atom/string short name
%% such as "beat1", or a full "beat1@host" name for longnames.
%% DistPeers: [NodeAtom] to net_adm:ping after startup.
start(undefined, _DistPeers) -> ok;
start(NodeName, DistPeers) when is_list(NodeName) ->
    start(list_to_atom(NodeName), DistPeers);
start(NodeName, DistPeers) when is_atom(NodeName) ->
    Type = case string:find(atom_to_list(NodeName), "@") of
               nomatch -> shortnames;
               _ -> longnames
           end,
    case net_kernel:start([NodeName, Type]) of
        {ok, _Pid} ->
            io:format("distributed node: ~p~n", [node()]),
            ping_peers(DistPeers),
            ok;
        {error, Reason} ->
            {error, {net_kernel_start_failed, Reason}}
    end.

ping_peers([]) -> [];
ping_peers(Peers) ->
    Results = [{Peer, net_adm:ping(Peer)} || Peer <- Peers],
    lists:foreach(fun({Peer, Res}) ->
                          io:format("dist peer ~p: ~p~n", [Peer, Res])
                  end, Results),
    Results.
