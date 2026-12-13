%%% Integration tests against the real server.
%%%   BEAT_ADDR=127.0.0.1:5555 make test
%%% Optional mTLS: BEAT_TLS_ADDR + BEAT_TLS_CA/CERT/KEY.
%%% Without BEAT_ADDR the suite reports itself skipped (the Makefile
%%% `test` target starts a local server when zig-out/bin/beat-zig
%%% exists, so `make test` alone exercises the real thing).
-module(beat_tests).
-include_lib("eunit/include/eunit.hrl").

addr() ->
    case os:getenv("BEAT_ADDR") of
        false -> undefined;
        S ->
            [Host, Port] = string:split(S, ":", trailing),
            #{host => Host, port => list_to_integer(Port), timeout => 5000}
    end.

uniq(Prefix) ->
    iolist_to_binary([Prefix, "-",
                      integer_to_binary(erlang:unique_integer([positive]))]).

with_client(Fun) ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            {ok, C} = beat:connect(Opts),
            try Fun(C)
            after beat:close(C)
            end
    end.

%% eunit default per-test timeout is 5s; a loaded shared box
%% needs more. Each case gets 60s.
beat_tests_test_() ->
    [{timeout, 60, fun basic_ops_case /0},
     {timeout, 60, fun counters_case /0},
     {timeout, 60, fun sets_case /0},
     {timeout, 60, fun expire_ttl_case /0},
     {timeout, 60, fun pipeline_case /0},
     {timeout, 60, fun validation_case /0},
     {timeout, 60, fun server_error_case /0},
     {timeout, 60, fun generic_command_case /0},
     {timeout, 60, fun pubsub_case /0},
     {timeout, 60, fun pubsub_same_conn_case /0},
     {timeout, 60, fun pool_case /0},
     {timeout, 60, fun pool_ping_on_acquire_case /0},
     {timeout, 60, fun reconnect_case /0},
     {timeout, 60, fun closed_case /0},
     {timeout, 60, fun mtls_case /0}].

basic_ops_case() ->
    with_client(fun(C) ->
        K = uniq("basic"),
        ?assertEqual(ok, beat:ping(C)),
        ?assertEqual({ok, undefined}, beat:get(C, K)),
        ?assertEqual(ok, beat:set(C, K, <<"hello">>)),
        ?assertEqual({ok, <<"hello">>}, beat:get(C, K)),
        %% 4096-byte value round trip
        Big = binary:copy(<<"x">>, 4096),
        ?assertEqual(ok, beat:set(C, K, Big)),
        ?assertEqual({ok, Big}, beat:get(C, K)),
        ?assertEqual({ok, true}, beat:del(C, K)),
        ?assertEqual({ok, false}, beat:del(C, K)),
        ?assertEqual({ok, undefined}, beat:get(C, K))
    end).

counters_case() ->
    with_client(fun(C) ->
        K = uniq("ctr"),
        ?assertEqual({ok, 1}, beat:incr(C, K)),
        ?assertEqual({ok, 11}, beat:incrby(C, K, 10)),
        ?assertEqual({ok, 8}, beat:decr(C, K, 3)),
        ?assertEqual({ok, 7}, beat:decr(C, K)),
        ?assertEqual({ok, 7}, beat:incrby(C, K, 0)),
        ?assertEqual({ok, -3}, beat:incrby(C, K, -10)),
        %% namespace independence: SET does not clobber the counter
        ?assertEqual(ok, beat:set(C, K, <<"v">>)),
        ?assertEqual({ok, <<"v">>}, beat:get(C, K)),
        ?assertEqual({ok, -2}, beat:incr(C, K))
    end).

sets_case() ->
    with_client(fun(C) ->
        K = uniq("set"),
        ?assertEqual({ok, 0}, beat:card(C, K)),
        ?assertEqual({ok, []}, beat:members(C, K)),
        ?assertEqual(ok, beat:addset(C, K, <<"b">>)),
        ?assertEqual(ok, beat:addset(C, K, <<"a">>)),
        ?assertEqual(ok, beat:addset(C, K, <<"a">>)),
        ?assertEqual({ok, true}, beat:hasset(C, K, <<"a">>)),
        ?assertEqual({ok, false}, beat:hasset(C, K, <<"zz">>)),
        ?assertEqual({ok, 2}, beat:card(C, K)),
        ?assertEqual({ok, [<<"a">>, <<"b">>]}, beat:members(C, K)),
        ?assertEqual({ok, true}, beat:delset(C, K, <<"a">>)),
        ?assertEqual({ok, false}, beat:delset(C, K, <<"a">>)),
        ?assertEqual({ok, [<<"b">>]}, beat:members(C, K))
    end).

expire_ttl_case() ->
    with_client(fun(C) ->
        K = uniq("exp"),
        ?assertEqual({ok, -2}, beat:ttl(C, K)),
        ?assertEqual({ok, false}, beat:expire(C, K, 60)),
        ?assertEqual(ok, beat:set(C, K, <<"v">>)),
        ?assertEqual({ok, -1}, beat:ttl(C, K)),
        ?assertEqual({ok, true}, beat:expire(C, K, 60)),
        {ok, TTL} = beat:ttl(C, K),
        ?assert(TTL > 0 andalso TTL =< 60),
        %% SET clears expiry
        ?assertEqual(ok, beat:set(C, K, <<"v2">>)),
        ?assertEqual({ok, -1}, beat:ttl(C, K)),
        %% EXPIRE 0 deletes immediately
        ?assertEqual({ok, true}, beat:expire(C, K, 0)),
        ?assertEqual({ok, undefined}, beat:get(C, K))
    end).

pipeline_case() ->
    with_client(fun(C) ->
        K = uniq("pipe"),
        ?assertEqual({ok, [ok, {ok, <<"1">>}, {ok, 1}, ok, {ok, true}]},
                     beat:pipeline(C, [{set, K, <<"1">>}, {get, K},
                                       {incr, uniq("pipectr")},
                                       {addset, K, <<"m">>},
                                       {hasset, K, <<"m">>}])),
        %% server error inside a pipeline is a per-command result
        ?assertMatch({ok, [{error, {server, _}}, ok]},
                     beat:pipeline(C, [{command, <<"NOSUCHCMD">>, []}, {ping}])),
        %% invalid token anywhere sends nothing
        K2 = uniq("pipebad"),
        ?assertMatch({error, {invalid_token, _}},
                     beat:pipeline(C, [{set, K2, <<"v">>}, {get, <<"bad key">>}])),
        ?assertEqual({ok, undefined}, beat:get(C, K2))
    end).

validation_case() ->
    with_client(fun(C) ->
        ?assertMatch({error, {invalid_token, _}}, beat:get(C, <<"has space">>)),
        ?assertMatch({error, {invalid_token, _}}, beat:get(C, <<>>)),
        ?assertMatch({error, {invalid_token, _}},
                     beat:get(C, binary:copy(<<"k">>, 257))),
        ?assertMatch({error, {invalid_token, _}},
                     beat:set(C, <<"k">>, binary:copy(<<"v">>, 4097))),
        ?assertMatch({error, {invalid_token, _}}, beat:decr(C, <<"k">>, -1)),
        ?assertMatch({error, {invalid_token, _}}, beat:expire(C, <<"k">>, -5)),
        %% connection still usable: nothing was sent
        ?assertEqual(ok, beat:ping(C))
    end).

server_error_case() ->
    with_client(fun(C) ->
        ?assertMatch({error, {server, _}},
                     beat:command(C, <<"NOSUCHCMD">>, [])),
        ?assertEqual(server, beat:kind(beat:command(C, <<"NOSUCHCMD">>, []))),
        ?assertEqual(ok, beat:ping(C))
    end).

generic_command_case() ->
    with_client(fun(C) ->
        K = uniq("gen"),
        ?assertEqual({ok, <<"OK">>}, beat:command(C, <<"SET">>, [K, <<"gv">>])),
        ?assertEqual({ok, <<"gv">>}, beat:command(C, <<"GET">>, [K])),
        ?assertEqual({ok, <<"PONG">>}, beat:command(C, <<"PING">>, []))
    end).

pubsub_case() ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            Chan = uniq("chan"),
            {ok, Sub} = beat:subscribe_conn(Opts, Chan),
            {ok, C} = beat:connect(Opts),
            try
                ?assertEqual({ok, 1}, beat:publish(C, Chan, <<"hello">>)),
                receive
                    {beat_msg, Chan, <<"hello">>} -> ok
                after 3000 -> ?assert(false)
                end,
                %% no subscribers on another channel
                ?assertEqual({ok, 0}, beat:publish(C, uniq("none"), <<"x">>))
            after
                Sub ! beat_close,
                beat:close(C)
            end
    end.

pubsub_same_conn_case() ->
    with_client(fun(C) ->
        Chan = uniq("sameconn"),
        ?assertEqual({ok, 1}, beat:subscribe(C, Chan)),
        %% idempotent per channel
        ?assertEqual({ok, 1}, beat:subscribe(C, Chan)),
        ?assertEqual({ok, 1}, beat:publish(C, Chan, <<"self">>)),
        %% delivery may arrive before/after the PUBLISH reply; the
        %% SDK stashes it either way
        ?assertEqual({ok, Chan, <<"self">>}, beat:recv_msg(C, 3000)),
        ?assertEqual(ok, beat:ping(C))
    end).

pool_case() ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            {ok, Pool} = beat_pool:start_link(Opts#{size => 2}),
            try
                ?assertEqual(ok, beat_pool:with_client(Pool, fun(C) -> beat:ping(C) end)),
                {ok, A} = beat_pool:checkout(Pool),
                {ok, B} = beat_pool:checkout(Pool),
                ?assertEqual({error, pool_exhausted}, beat_pool:try_checkout(Pool)),
                ?assertEqual({error, timeout}, beat_pool:checkout(Pool, 100)),
                ok = beat_pool:checkin(Pool, A),
                {ok, A2} = beat_pool:try_checkout(Pool),
                ?assertEqual(ok, beat:ping(A2)),
                %% broken checkin discards; next checkout redials
                ok = beat_pool:checkin(Pool, A2, broken),
                {ok, A3} = beat_pool:checkout(Pool, 3000),
                ?assertEqual(ok, beat:ping(A3)),
                ok = beat_pool:checkin(Pool, A3),
                ok = beat_pool:checkin(Pool, B),
                Stats = beat_pool:stats(Pool),
                ?assertEqual(2, maps:get(total, Stats)),
                %% concurrent borrowers
                Parent = self(),
                [spawn(fun() ->
                           R = beat_pool:with_client(Pool, fun(C) ->
                               K = uniq("pool"),
                               ok = beat:set(C, K, <<"v">>),
                               beat:get(C, K)
                           end),
                           Parent ! {done, R}
                       end) || _ <- lists:seq(1, 20)],
                Results = [receive {done, R} -> R after 10000 -> timeout end
                           || _ <- lists:seq(1, 20)],
                ?assertEqual(lists:duplicate(20, {ok, <<"v">>}), Results)
            after
                beat_pool:stop(Pool)
            end
    end.

pool_ping_on_acquire_case() ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            {ok, Pool} = beat_pool:start_link(
                           Opts#{size => 1, prewarm => true,
                                 ping_on_acquire => true}),
            try
                ?assertEqual(ok, beat_pool:with_client(Pool, fun(C) -> beat:ping(C) end)),
                ?assertEqual(ok, beat_pool:with_client(Pool, fun(C) -> beat:ping(C) end))
            after
                beat_pool:stop(Pool)
            end
    end.

reconnect_case() ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            {ok, C} = beat:connect(Opts),
            ?assertEqual(ok, beat:ping(C)),
            {ok, C2} = beat:reconnect(C),
            ?assertEqual(ok, beat:ping(C2)),
            beat:close(C2),
            %% dial-only retry against a dead port: bounded, typed
            Dead = Opts#{port => 1, timeout => 300},
            ?assertMatch({error, {io, _}},
                         beat:connect_retry(Dead, #{attempts => 2,
                                                    initial_ms => 10,
                                                    max_ms => 20}))
    end.

closed_case() ->
    case addr() of
        undefined -> {skip, "BEAT_ADDR not set"};
        Opts ->
            {ok, C} = beat:connect(Opts),
            ok = beat:close(C),
            ?assert(beat:is_closed(C)),
            ?assertEqual({error, closed}, beat:ping(C)),
            ?assertEqual(ok, beat:close(C))
    end.

mtls_case() ->
    case {os:getenv("BEAT_TLS_ADDR"), os:getenv("BEAT_TLS_CA")} of
        {false, _} -> {skip, "BEAT_TLS_ADDR not set"};
        {_, false} -> {skip, "BEAT_TLS_CA not set"};
        {Addr, CA} ->
            [Host, Port] = string:split(Addr, ":", trailing),
            Base = #{host => Host, port => list_to_integer(Port), timeout => 5000},
            ServerName = case os:getenv("BEAT_TLS_SERVER_NAME") of
                             false -> "localhost";
                             SN -> SN
                         end,
            Tls = #{cacertfile => CA, server_name => ServerName,
                    certfile => os:getenv("BEAT_TLS_CERT"),
                    keyfile => os:getenv("BEAT_TLS_KEY")},
            {ok, C} = beat:connect(Base#{tls => Tls}),
            ?assertEqual(ok, beat:ping(C)),
            beat:close(C),
            %% no client certificate: cannot run commands (TLS 1.3 may
            %% surface this on first op rather than at connect)
            case beat:connect(Base#{tls => #{cacertfile => CA,
                                              server_name => ServerName}}) of
                {ok, C2} ->
                    ?assertMatch({error, _}, beat:ping(C2)),
                    beat:close(C2);
                {error, _} -> ok
            end
    end.
