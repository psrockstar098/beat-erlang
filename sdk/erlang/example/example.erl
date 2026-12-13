%% escript-style example: erlc -o ebin src/*.erl example/example.erl
%%   erl -noshell -pa ebin -s example main -s init stop
-module(example).
-export([main/0]).
main() ->
    {ok, C} = beat:connect(#{host => "127.0.0.1", port => 5555}),
    ok = beat:set(C, <<"greeting">>, <<"hello">>),
    {ok, V} = beat:get(C, <<"greeting">>),
    {ok, N} = beat:incr(C, <<"visits">>),
    {ok, Results} = beat:pipeline(C, [{set, <<"a">>, <<"1">>}, {get, <<"a">>}]),
    io:format("greeting=~s visits=~p pipeline=~p~n", [V, N, Results]),
    {ok, Pool} = beat_pool:start_link(#{host => "127.0.0.1", port => 5555, size => 4}),
    ok = beat_pool:with_client(Pool, fun(P) -> beat:ping(P) end),
    beat_pool:stop(Pool),
    beat:close(C),
    ok.
