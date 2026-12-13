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
            %% Parity ops replicate too: PN-Counter (INCRBY/DECR),
            %% DELSET tombstones, EXPIRE deadlines, 4096-byte
            %% values. INCRBY pn 0 is a pollable read of the
            %% merged total (it changes nothing).
            ?assertEqual(<<":10">>, cmd(A, <<"INCRBY pn 10">>)),
            ?assertEqual(<<":7">>, cmd(A, <<"DECR pn 3">>)),
            ?assertEqual(<<":7">>,
                         poll_cmd(B, <<"INCRBY pn 0">>, <<":7">>, 5000)),
            ?assertEqual(<<"+OK">>, cmd(A, <<"ADDSET ds x">>)),
            ?assertEqual(<<"+OK">>, cmd(A, <<"ADDSET ds y">>)),
            ?assertEqual(<<":1">>, cmd(A, <<"DELSET ds x">>)),
            %% Poll y-present then x-absent: CARD==1 alone could
            %% pass transiently with only x replicated so far.
            ?assertEqual(<<":1">>, poll_hasset(B, <<"ds">>, <<"y">>, 5000)),
            ?assertEqual(<<":0">>,
                         poll_cmd(B, <<"HASSET ds x">>, <<":0">>, 5000)),
            ?assertEqual(<<":1">>, cmd(B, <<"CARD ds">>)),
            ?assertEqual(<<"*1">>, cmd(B, <<"MEMBERS ds">>)),
            ?assertEqual(<<"$y">>, recv_line(B)),
            ?assertEqual(<<"+OK">>, cmd(A, <<"SET expk v">>)),
            ?assertEqual(<<":1">>, cmd(A, <<"EXPIRE expk 100">>)),
            ?assertEqual(<<"$v">>, poll_get(B, <<"expk">>, <<"$v">>, 5000)),
            TtlB = poll_ttl(B, <<"expk">>, 5000),
            ?assert(TtlB > 90 andalso TtlB =< 100),
            Big = binary:copy(<<"w">>, 4096),
            ?assertEqual(<<"+OK">>, cmd(A, <<"SET bigrep ", Big/binary>>)),
            ?assertEqual(<<"$", Big/binary>>,
                         poll_get(B, <<"bigrep">>, <<"$", Big/binary>>, 5000)),
            %% Unauthenticated gossip from an unknown sender must
            %% not write state or trigger a dump (strict mode:
            %% both nodes configured each other as peers).
            ok = unauthenticated_gossip_rejected(A),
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
                    [binary, {packet, line}, {active, false},
                     {buffer, 16384}, {packet_size, 16384}], 5000).

cmd(Sock, Line) ->
    ok = gen_tcp:send(Sock, <<Line/binary, "\n">>),
    recv_line(Sock).

recv_line(Sock) ->
    {ok, Reply} = gen_tcp:recv(Sock, 0, 5000),
    binary:part(Reply, 0, byte_size(Reply) - 1).

%% Poll any idempotent command until it returns Expected.
poll_cmd(Sock, Line, Expected, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    poll_cmd_loop(Sock, Line, Expected, Deadline).

poll_cmd_loop(Sock, Line, Expected, Deadline) ->
    Reply = cmd(Sock, Line),
    case Reply of
        Expected -> Reply;
        _ ->
            case erlang:monotonic_time(millisecond) < Deadline of
                true ->
                    timer:sleep(200),
                    poll_cmd_loop(Sock, Line, Expected, Deadline);
                false -> Reply
            end
    end.

%% TTL until a positive remaining-seconds reply shows up.
poll_ttl(Sock, Key, TimeoutMs) ->
    Deadline = erlang:monotonic_time(millisecond) + TimeoutMs,
    poll_ttl_loop(Sock, Key, Deadline).

poll_ttl_loop(Sock, Key, Deadline) ->
    <<":", Num/binary>> = cmd(Sock, <<"TTL ", Key/binary>>),
    N = binary_to_integer(Num),
    case N > 0 orelse erlang:monotonic_time(millisecond) >= Deadline of
        true -> N;
        false -> timer:sleep(200), poll_ttl_loop(Sock, Key, Deadline)
    end.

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

%% Attack the gossip TCP port of node A as an unknown sender:
%% a kv_op write, a join and a state_req claiming an unknown
%% identity/port. None may take effect: no key written, and no
%% members/state dump sent to the claimed gossip port (we listen
%% there and require silence). Malformed terms (novel atom --
%% binary_to_term [safe] must reject it -- and a schema-invalid
%% op claiming the real peer's identity) must not crash node A.
unauthenticated_gossip_rejected(A) ->
    ClaimPort = 19998,
    {ok, Listen} = gen_tcp:listen(ClaimPort, [binary, {packet, 4},
                                              {active, false},
                                              {reuseaddr, true}]),
    {ok, G} = gen_tcp:connect("127.0.0.1", ?PORT_A + 1000,
                              [binary, {packet, 4}, {active, false}], 5000),
    Send = fun(Term) -> ok = gen_tcp:send(G, term_to_binary(Term)) end,
    Send({kv_op, <<"evil-node">>, ClaimPort, {set, <<"evilkey">>, <<"pwned">>}}),
    Send({join, <<"evil-node">>, ClaimPort - 1000, ClaimPort}),
    Send({state_req, <<"evil-node">>, ClaimPort}),
    %% Novel atom: rejected by binary_to_term(..., [safe]) in the
    %% server VM (this atom exists only in the test VM).
    Novel = list_to_atom("zz_novel_atom_" ++
                         integer_to_list(erlang:unique_integer([positive]))),
    Send({Novel, <<"x">>}),
    %% Schema-invalid op even claiming peer B's gossip port:
    %% non-printable key must be dropped by op validation.
    Send({kv_op, <<"evil-node">>, ?PORT_B + 1000,
          {set, <<1, 2, 3>>, <<"pwned">>}}),
    Send({state, <<"evil-node">>, ClaimPort,
          [{set, <<"evilkey2">>, <<"pwned">>}]}),
    %% No dump may arrive at the claimed port.
    ?assertEqual({error, timeout}, gen_tcp:accept(Listen, 700)),
    ok = gen_tcp:close(G),
    ok = gen_tcp:close(Listen),
    timer:sleep(300),
    ?assertEqual(<<"$-1">>, cmd(A, <<"GET evilkey">>)),
    ?assertEqual(<<"$-1">>, cmd(A, <<"GET evilkey2">>)),
    ?assertEqual(<<"+PONG">>, cmd(A, <<"PING">>)),
    ?assertEqual(<<"$replval">>, cmd(A, <<"GET replkey">>)),
    ok.
