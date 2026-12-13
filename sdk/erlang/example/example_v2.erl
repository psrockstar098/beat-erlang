%%% BEAT v2 example: HELLO, ops, batch, pub/sub, pool.
%%%   erlc -o ebin src/*.erl example/example_v2.erl
%%%   erl -noshell -pa ebin -s example_v2 main
-module(example_v2).
-export([main/0]).

main() ->
    Opts = #{host => "127.0.0.1", port => 5555, fallback_v1 => true},
    {ok, C} = beat_v2:connect(Opts),
    io:format("protocol v~p~n", [beat_v2:protocol_version(C)]),
    {ok, ok} = beat_v2:set(C, <<"greeting">>, <<"hello">>),
    {ok, Greeting} = beat_v2:get(C, <<"greeting">>),
    io:format("~s~n", [Greeting]),
    {ok, Visits} = beat_v2:incr(C, <<"visits">>),
    io:format("~p~n", [Visits]),
    {ok, Results} = beat_v2:batch(C, [{set, <<"a">>, <<"1">>},
                                      {get, <<"a">>},
                                      {incr, <<"visits">>}]),
    io:format("~p batch results~n", [length(Results)]),
    {ok, ok} = beat_v2:subscribe(C, <<"news">>),
    {ok, Pub} = beat_v2:connect(Opts),
    {ok, _} = beat_v2:publish(Pub, <<"news">>, <<"hello subscribers">>),
    {ok, Push} = beat_v2:recv_push(C, 5000),
    io:format("push seq=~p payload=~s~n",
              [maps:get(seq, Push), maps:get(payload, Push)]),
    ok = beat_v2:close(Pub),
    ok = beat_v2:close(C),
    {ok, Pool} = beat_v2_pool:start_link(Opts#{size => 8}),
    {ok, V} = beat_v2_pool:with_client(Pool, fun(Conn) ->
                  beat_v2:get(Conn, <<"greeting">>)
              end),
    io:format("pool get: ~s~n", [V]),
    ok = beat_v2_pool:stop(Pool),
    halt(0).
