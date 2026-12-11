%% @doc Two-node gossip replication test, run against two REAL
%% server processes spawned via run.sh on localhost:
%%   node A tcp 15561 (gossip 16561), node B tcp 15562 (gossip 16562)
%% Write to A, read from B (and back) within 5s.
-module(beat_gossip_test).
-include_lib("eunit/include/eunit.hrl").

-define(PORT_A, 15561).
-define(PORT_B, 15562).
-define(DIR_A, "/tmp/beat-gossip-a").
-define(DIR_B, "/tmp/beat-gossip-b").

gossip_test_() ->
    {timeout, 120, fun two_node_replication/0}.

two_node_replication() ->
    _ = os:cmd("rm -rf " ++ ?DIR_A ++ " " ++ ?DIR_B),
    %% The spawn string records the beam's OS pid: `exec` keeps
    %% the pid, so the file holds the beam pid for cleanup.
    %% (Needed because erlang:halt() at the end of `make test`
    %% does not kill spawned children, and a leaked beam holds
    %% the make pipeline's stdout pipe open, hanging the run.)
    PortA = open_port({spawn, "sh -c 'echo $$ > /tmp/beat-gossip-a.pid; exec ./run.sh --port 15561 --data-dir /tmp/beat-gossip-a --peers 127.0.0.1:15562'"},
                      [{cd, "."}, exit_status]),
    PortB = open_port({spawn, "sh -c 'echo $$ > /tmp/beat-gossip-b.pid; exec ./run.sh --port 15562 --data-dir /tmp/beat-gossip-b --peers 127.0.0.1:15561'"},
                      [{cd, "."}, exit_status]),
    try
        ok = wait_listening(?PORT_A, 30),
        ok = wait_listening(?PORT_B, 30),
        {ok, A} = connect(?PORT_A),
        {ok, B} = connect(?PORT_B),
        try
            ?assertEqual(<<"+OK">>, cmd(A, <<"SET replkey replval">>)),
            ?assertEqual(<<":1">>, cmd(A, <<"INCR repcnt">>)),
            ?assertEqual(<<"+OK">>, cmd(A, <<"ADDSET repset mem">>)),
            %% Read from B: must converge within ~5s. Each key
            %% replicates independently (parallel writer shards on
            %% A, separate gossip datagrams), so GET converging
            %% does NOT imply ADDSET has landed yet — poll both
            %% read-only checks instead of asserting HASSET once.
            %% (Asserting it immediately flaked ~40% locally and
            %% failed CI twice after the fair-fight sharding.)
            ?assertEqual(<<"$replval">>, poll_get(B, <<"replkey">>, <<"$replval">>, 5000)),
            ?assertEqual(<<":1">>, poll_hasset(B, <<"repset">>, <<"mem">>, 5000)),
            %% B's INCR returning :2 proves A's :1 already merged
            %% into B's G-Counter. (INCR mutates, so it cannot be
            %% polled; its broadcast was cast between SET's and
            %% ADDSET's, both of which have converged above.)
            ?assertEqual(<<":2">>, cmd(B, <<"INCR repcnt">>)),
            %% And back: B adds to a new set, A must see it
            %% (HASSET is read-only, so polling it is safe).
            ?assertEqual(<<"+OK">>, cmd(B, <<"ADDSET backset mem2">>)),
            ?assertEqual(<<":1">>, poll_hasset(A, <<"backset">>, <<"mem2">>, 5000)),
            ok = gen_tcp:close(A),
            ok = gen_tcp:close(B)
        after
            catch gen_tcp:close(A),
            catch gen_tcp:close(B)
        end
    after
        %% Closing the port terminates the spawned beam; the pid
        %% files are the backstop (see the spawn strings above).
        catch port_close(PortA),
        catch port_close(PortB),
        timer:sleep(500),
        _ = os:cmd("kill $(cat /tmp/beat-gossip-a.pid 2>/dev/null) 2>/dev/null; kill $(cat /tmp/beat-gossip-b.pid 2>/dev/null) 2>/dev/null; true"),
        timer:sleep(500),
        _ = os:cmd("rm -rf " ++ ?DIR_A ++ " " ++ ?DIR_B)
    end.

connect(Port) ->
    gen_tcp:connect("127.0.0.1", Port,
                    [binary, {packet, line}, {active, false}], 5000).

cmd(Sock, Line) ->
    ok = gen_tcp:send(Sock, <<Line/binary, "\n">>),
    {ok, Reply} = gen_tcp:recv(Sock, 0, 5000),
    binary:part(Reply, 0, byte_size(Reply) - 1).

wait_listening(_Port, 0) -> {error, not_listening};
wait_listening(Port, Tries) ->
    case gen_tcp:connect("127.0.0.1", Port, [binary, {active, false}], 500) of
        {ok, S} -> gen_tcp:close(S), ok;
        {error, _} -> timer:sleep(500), wait_listening(Port, Tries - 1)
    end.

%% GET until the expected value shows up (replication is eventual).
poll_get(Sock, Key, Expected, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    poll_get_loop(Sock, Key, Expected, Deadline).

poll_get_loop(Sock, Key, Expected, Deadline) ->
    Reply = cmd(Sock, <<"GET ", Key/binary>>),
    case Reply of
        Expected -> Reply;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(200), poll_get_loop(Sock, Key, Expected, Deadline);
                false -> Reply
            end
    end.

%% HASSET until the member shows up (read-only, safe to poll).
poll_hasset(Sock, Key, Member, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    poll_hasset_loop(Sock, Key, Member, Deadline).

poll_hasset_loop(Sock, Key, Member, Deadline) ->
    Reply = cmd(Sock, <<"HASSET ", Key/binary, " ", Member/binary>>),
    case Reply of
        <<":1">> -> Reply;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true -> timer:sleep(200), poll_hasset_loop(Sock, Key, Member, Deadline);
                false -> Reply
            end
    end.
