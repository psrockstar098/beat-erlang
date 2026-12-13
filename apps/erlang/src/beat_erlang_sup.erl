%% @doc Top supervisor: one_for_one.
%% Children (start order matters):
%%   beat_kv        - ETS store + WAL + snapshots
%%   beat_pubsub    - local PUBLISH/SUBSCRIBE registry
%%   beat_conn_sup  - simple_one_for_one supervisor for connections
%%   beat_gossip    - SWIM-lite UDP gossip + replication
%%   beat_acceptor  - TCP/TLS listener + acceptor pool (LAST: no
%%                    client write is accepted before gossip is up
%%                    to broadcast it, and the join state dump can
%%                    land before the first read is served)
-module(beat_erlang_sup).
-behaviour(supervisor).

-export([start_link/0]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

init([]) ->
    Port = app_env(port, 5555),
    DataDir = app_env(data_dir, "./data"),
    Peers = app_env(peers, []),
    GossipFlag = app_env(gossip, false),
    Tls = app_env(tls, false),
    SupFlags = #{strategy => one_for_one, intensity => 5, period => 10},
    Kv = #{id => beat_kv,
           start => {beat_kv, start_link, [DataDir]},
           restart => permanent, shutdown => 5000,
           type => worker, modules => [beat_kv]},
    PubSub = #{id => beat_pubsub,
               start => {beat_pubsub, start_link, []},
               restart => permanent, shutdown => 5000,
               type => worker, modules => [beat_pubsub]},
    ConnSup = #{id => beat_conn_sup,
                start => {beat_conn_sup, start_link, []},
                restart => permanent, shutdown => 5000,
                type => supervisor, modules => [beat_conn_sup]},
    Acceptor = #{id => beat_acceptor,
                 start => {beat_acceptor, start_link, [Port, DataDir, Tls]},
                 restart => permanent, shutdown => 5000,
                 type => worker, modules => [beat_acceptor]},
    Gossip = #{id => beat_gossip,
               start => {beat_gossip, start_link, [Port, DataDir, Peers, GossipFlag]},
               restart => permanent, shutdown => 5000,
               type => worker, modules => [beat_gossip]},
    {ok, {SupFlags, [Kv, PubSub, ConnSup, Gossip, Acceptor]}}.

app_env(Key, Default) ->
    case application:get_env(beat_erlang, Key) of
        {ok, Value} -> Value;
        undefined -> Default
    end.
