%% @doc End-to-end protocol tests against a live server started via
%% the OTP application: full command set, malformed input, and the
%% supervision proof -- CRASH kills exactly one connection actor
%% while the server keeps serving other connections and accepts
%% new ones afterwards.
-module(beat_protocol_test).
-include_lib("eunit/include/eunit.hrl").

-define(PORT, 15551).
-define(DATA_DIR, "/tmp/beat-proto-test").

protocol_test_() ->
    {timeout, 60, fun protocol/0}.

protocol() ->
    _ = os:cmd("rm -rf " ++ ?DATA_DIR),
    %% Load first: application:load applies the .app env defaults,
    %% so set_env must come after load, before start.
    ok = application:load(beat_erlang),
    ok = application:set_env(beat_erlang, port, ?PORT),
    ok = application:set_env(beat_erlang, data_dir, ?DATA_DIR),
    ok = application:set_env(beat_erlang, peers, []),
    ok = application:set_env(beat_erlang, gossip, false),
    ok = application:set_env(beat_erlang, tls, false),
    {ok, _} = application:ensure_all_started(beat_erlang),
    try
        {ok, A} = connect(),
        {ok, B} = connect(),
        ?assertEqual(<<"+PONG">>, cmd(A, <<"PING">>)),
        ?assertEqual(<<"+OK">>, cmd(A, <<"SET foo bar">>)),
        ?assertEqual(<<"$bar">>, cmd(A, <<"GET foo">>)),
        ?assertEqual(<<"$-1">>, cmd(A, <<"GET missing">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"INCR cnt">>)),
        ?assertEqual(<<":2">>, cmd(A, <<"INCR cnt">>)),
        ?assertEqual(<<"+OK">>, cmd(A, <<"ADDSET s m1">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"HASSET s m1">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"HASSET s m2">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"DEL foo">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"DEL foo">>)),
        ?assertEqual(<<"$-1">>, cmd(A, <<"GET foo">>)),
        %% No peers + no --gossip: the gossip port binds nothing.
        ?assertEqual({error, econnrefused},
                     gen_tcp:connect("127.0.0.1", ?PORT + 1000,
                                     [binary, {active, false}], 1000)),
        %% Malformed / unknown input -> -ERR, connection stays up.
        %% The unknown command is never reflected back raw.
        ?assertEqual(<<"-ERR unknown command">>, cmd(A, <<"BOGUS">>)),
        ?assertEqual(<<"-ERR unknown command">>,
                     cmd(A, <<27, "[31mEVIL">>)),
        ?assertMatch(<<"-ERR", _/binary>>, cmd(A, <<"SET onlyone">>)),
        ?assertMatch(<<"-ERR", _/binary>>, cmd(A, <<"GET">>)),
        ?assertEqual(<<"+PONG">>, cmd(A, <<"PING">>)),
        %% CRASH: connection A dies, B is unaffected, new
        %% connections still work (supervision proof).
        ok = gen_tcp:send(A, <<"CRASH\n">>),
        ?assertEqual({error, closed}, gen_tcp:recv(A, 0, 2000)),
        ?assertEqual(<<"+PONG">>, cmd(B, <<"PING">>)),
        ?assertEqual(<<"$-1">>, cmd(B, <<"GET foo">>)),
        {ok, C} = connect(),
        ?assertEqual(<<"+PONG">>, cmd(C, <<"PING">>)),
        ?assertEqual(<<":3">>, cmd(C, <<"INCR cnt">>)),
        ok = gen_tcp:send(C, <<"QUIT\n">>),
        ?assertEqual({error, closed}, gen_tcp:recv(C, 0, 2000)),
        ok = gen_tcp:close(B),
        ok = gen_tcp:close(A)
    after
        ok = application:stop(beat_erlang),
        _ = os:cmd("rm -rf " ++ ?DATA_DIR)
    end.

connect() ->
    gen_tcp:connect("127.0.0.1", ?PORT,
                    [binary, {packet, line}, {active, false}], 5000).

cmd(Sock, Line) ->
    ok = gen_tcp:send(Sock, <<Line/binary, "\n">>),
    {ok, Reply} = gen_tcp:recv(Sock, 0, 5000),
    %% {packet, line} keeps the trailing newline; strip it.
    binary:part(Reply, 0, byte_size(Reply) - 1).
