%% @doc simple_one_for_one supervisor for per-connection actors.
%% Children are temporary: a crashed connection actor is NOT
%% restarted (there is no socket to resume), the supervisor itself
%% stays up and keeps accepting new connections.
-module(beat_conn_sup).
-behaviour(supervisor).

-export([start_link/0, start_conn/2]).
-export([init/1]).

start_link() ->
    supervisor:start_link({local, ?MODULE}, ?MODULE, []).

start_conn(Socket, Transport) ->
    supervisor:start_child(?MODULE, [Socket, Transport]).

init([]) ->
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
