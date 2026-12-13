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
        %% Parity: sets (DELSET/CARD/MEMBERS, sorted *-framing).
        ?assertEqual(<<"+OK">>, cmd(A, <<"ADDSET s m2">>)),
        ?assertEqual(<<":2">>, cmd(A, <<"CARD s">>)),
        ?assertEqual(<<"*2">>, cmd(A, <<"MEMBERS s">>)),
        ?assertEqual(<<"$m1">>, recv_line(A)),
        ?assertEqual(<<"$m2">>, recv_line(A)),
        ?assertEqual(<<":1">>, cmd(A, <<"DELSET s m1">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"DELSET s m1">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"HASSET s m1">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"CARD s">>)),
        ?assertEqual(<<"*0">>, cmd(A, <<"MEMBERS nosuch">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"CARD nosuch">>)),
        %% Parity: counters (INCRBY signed, DECR magnitude).
        ?assertEqual(<<":12">>, cmd(A, <<"INCRBY cnt 10">>)),
        ?assertEqual(<<":9">>, cmd(A, <<"INCRBY cnt -3">>)),
        ?assertEqual(<<":8">>, cmd(A, <<"DECR cnt">>)),
        ?assertEqual(<<":3">>, cmd(A, <<"DECR cnt 5">>)),
        ?assertEqual(<<":-7">>, cmd(A, <<"DECR cnt 10">>)),
        ?assertEqual(<<"-ERR decrement delta must not be negative">>,
                     cmd(A, <<"DECR cnt -1">>)),
        ?assertEqual(<<"-ERR value is not an integer or out of range">>,
                     cmd(A, <<"INCRBY cnt 1.5">>)),
        ?assertEqual(<<"-ERR value is not an integer or out of range">>,
                     cmd(A, <<"INCRBY cnt 007">>)),
        ?assertEqual(<<"-ERR value is not an integer or out of range">>,
                     cmd(A, <<"INCRBY cnt 9223372036854775808">>)),
        %% Parity: expiry (TTL -2/-1/remaining, 0 = delete now,
        %% SET clears, short expiry really expires).
        ?assertEqual(<<":-2">>, cmd(A, <<"TTL nosuch">>)),
        ?assertEqual(<<":0">>, cmd(A, <<"EXPIRE nosuch 10">>)),
        ?assertEqual(<<"+OK">>, cmd(A, <<"SET temp x">>)),
        ?assertEqual(<<":-1">>, cmd(A, <<"TTL temp">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"EXPIRE temp 100">>)),
        Ttl = binary_to_integer(binary:part(cmd(A, <<"TTL temp">>), 1, 3)),
        ?assert(Ttl >= 99 andalso Ttl =< 100),
        ?assertEqual(<<"-ERR invalid expire time">>,
                     cmd(A, <<"EXPIRE temp -5">>)),
        ?assertEqual(<<"-ERR value is not an integer or out of range">>,
                     cmd(A, <<"EXPIRE temp soon">>)),
        ?assertEqual(<<"+OK">>, cmd(A, <<"SET temp y">>)),
        ?assertEqual(<<":-1">>, cmd(A, <<"TTL temp">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"EXPIRE temp 1">>)),
        timer:sleep(1100),
        ?assertEqual(<<"$-1">>, cmd(A, <<"GET temp">>)),
        ?assertEqual(<<":-2">>, cmd(A, <<"TTL temp">>)),
        %% Parity: larger values (4096 ok, 4097 rejected).
        Big = binary:copy(<<"v">>, 4096),
        ?assertEqual(<<"+OK">>, cmd(A, <<"SET bigval ", Big/binary>>)),
        ?assertEqual(<<"$", Big/binary>>, cmd(A, <<"GET bigval">>)),
        TooBig = binary:copy(<<"v">>, 4097),
        ?assertEqual(<<"-ERR value must be printable ASCII, 1-4096 bytes">>,
                     cmd(A, <<"SET bigval ", TooBig/binary>>)),
        %% Parity: pub/sub. B subscribes; A publishes; B gets the
        %% "! channel msg" delivery; counts are local subscribers.
        ?assertEqual(<<":0">>, cmd(A, <<"PUBLISH news early">>)),
        ?assertEqual(<<"+OK 1">>, cmd(B, <<"SUBSCRIBE news">>)),
        ?assertEqual(<<"+OK 1">>, cmd(B, <<"SUBSCRIBE news">>)),
        ?assertEqual(<<"+OK 2">>, cmd(B, <<"SUBSCRIBE sports">>)),
        ?assertEqual(<<":1">>, cmd(A, <<"PUBLISH news hello">>)),
        ?assertEqual(<<"! news hello">>, recv_line(B)),
        %% A subscribed publisher receives its own message too,
        %% and can still run normal commands while subscribed.
        ?assertEqual(<<"+OK 1">>, cmd(A, <<"SUBSCRIBE news">>)),
        ?assertEqual(<<":2">>, cmd(A, <<"PUBLISH news self">>)),
        ?assertEqual(<<"! news self">>, recv_line(A)),
        ?assertEqual(<<"! news self">>, recv_line(B)),
        ?assertEqual(<<"+PONG">>, cmd(B, <<"PING">>)),
        ?assertMatch(<<"-ERR wrong number of arguments for SUBSCRIBE">>,
                     cmd(A, <<"SUBSCRIBE">>)),
        ?assertMatch(<<"-ERR wrong number of arguments for DECR">>,
                     cmd(A, <<"DECR">>)),
        ?assertMatch(<<"-ERR wrong number of arguments for MEMBERS">>,
                     cmd(A, <<"MEMBERS">>)),
        %% No peers + no --gossip: the gossip port binds nothing.
        ?assertEqual({error, econnrefused},
                     gen_tcp:connect("127.0.0.1", ?PORT + 1000,
                                     [binary, {active, false}], 1000)),
        %% Malformed / unknown input -> -ERR, connection stays up.
        %% The unknown command is never reflected back raw.
        ?assertEqual(<<"-ERR unknown command">>, cmd(A, <<"BOGUS">>)),
        ?assertEqual(<<"-ERR unknown command">>,
                     cmd(A, <<27, "[31mEVIL">>)),
        ?assertEqual(<<"-ERR empty command">>, cmd(A, <<>>)),
        ?assertEqual(<<"-ERR empty command">>, cmd(A, <<"   ">>)),
        ?assertEqual(<<"-ERR unknown command">>, cmd(A, <<"ping">>)),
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
        ?assertEqual(<<":-6">>, cmd(C, <<"INCR cnt">>)),
        ok = gen_tcp:send(C, <<"QUIT\n">>),
        ?assertEqual({error, closed}, gen_tcp:recv(C, 0, 2000)),
        ok = gen_tcp:close(B),
        ok = gen_tcp:close(A)
    after
        ok = application:stop(beat_erlang),
        _ = os:cmd("rm -rf " ++ ?DATA_DIR)
    end.

connect() ->
    %% Buffer must hold the longest reply line ($ + 4096-byte
    %% value); {packet, line} chunks at the socket buffer size.
    gen_tcp:connect("127.0.0.1", ?PORT,
                    [binary, {packet, line}, {active, false},
                     {buffer, 16384}, {packet_size, 16384}], 5000).

cmd(Sock, Line) ->
    ok = gen_tcp:send(Sock, <<Line/binary, "\n">>),
    recv_line(Sock).

recv_line(Sock) ->
    {ok, Reply} = gen_tcp:recv(Sock, 0, 5000),
    %% {packet, line} keeps the trailing newline; strip it.
    binary:part(Reply, 0, byte_size(Reply) - 1).
