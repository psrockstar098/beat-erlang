%% @doc Sharded simple_one_for_one supervisors for connection actors.
%%
%% Children are temporary: a crashed connection actor is NOT
%% restarted (there is no socket to resume), the supervisors
%% themselves stay up and keep accepting new connections.
%%
%% Why sharded: supervisor:start_child/2 is a synchronous call, so
%% a single supervisor serialises every accept handoff. During a
%% connect burst the acceptors all queue behind that one process,
%% the listen queue drains slowly, SYNs overflow it and get
%% dropped, and clients time out on retransmit backoff (seen in
%% CI: 11 of the first 500 connects timed out, ramp aborted at
%% 489 held). Sixteen shard supervisors let handoffs run in
%% parallel. 64 shards, one per acceptor index (deterministic:
%% phash2(self()) left ~1/3 of shards unused and doubled up on
%% others, re-serialising part of the burst).
-module(beat_conn_sup).
-behaviour(supervisor).

-export([start_link/0, start_link_shard/1, start_conn/3]).
-export([init/1]).

-define(SHARDS, 64).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, top).

start_link_shard(I) ->
    supervisor:start_link({local, shard_name(I)}, ?MODULE, shard).

%% Acceptor Idx (1..64) always hands off through its own shard,
%% so no two acceptors ever queue on the same supervisor.
start_conn(Socket, Transport, AcceptorIdx) ->
    Shard = shard_name((AcceptorIdx - 1) rem ?SHARDS + 1),
    supervisor:start_child(Shard, [Socket, Transport]).

shard_name(I) ->
    list_to_atom("beat_conn_sup_" ++ integer_to_list(I)).

init(top) ->
    SupFlags = #{strategy => one_for_one,
                 intensity => 5,
                 period => 10},
    Children = [#{id => {beat_conn_sup_shard, I},
                  start => {?MODULE, start_link_shard, [I]},
                  restart => permanent,
                  shutdown => 5000,
                  type => supervisor,
                  modules => [?MODULE]}
                || I <- lists:seq(1, ?SHARDS)],
    {ok, {SupFlags, Children}};
init(shard) ->
    SupFlags = #{strategy => simple_one_for_one,
                 intensity => 10,
                 period => 60},
    Child = #{id => beat_conn,
              start => {beat_conn, start_link, []},
              restart => temporary,
              shutdown => 2000,
              type => worker,
              modules => [beat_conn]},
    {ok, {SupFlags, [Child]}}.
