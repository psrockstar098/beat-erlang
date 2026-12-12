%% @doc KV store coordinator + API.
%%
%% Architecture (idiomatic OTP, fair-fight revision 2026-12-11):
%%   * Reads (GET/HASSET) hit the public ETS table directly in the
%%     caller's process — no mailbox hop. The table has
%%     read_concurrency + write_concurrency.
%%   * Mutations route by phash2(Key) to one of N writer shards
%%     (beat_kv_shard), each a gen_server serialising its keys and
%%     group-committing its OWN raw WAL file: one file:write per
%%     batch, replies only after the write reaches the kernel,
%%     fdatasync batched ~2ms behind on a background process.
%%     That is exactly the Zig side's durability point
%%     (zig/src/wal.zig) — no stronger, no weaker.
%%   * This coordinator process owns the ETS table, WAL
%%     open/replay, shard startup, and snapshots. A snapshot pauses
%%     every shard (flush + queue), dumps ETS, rotates the WAL,
%%     then resumes the shards.
%%
%% The previous design funnelled every command — reads included —
%% through this one gen_server and called disk_log:sync per
%% mutation. At 50k connections that single mailbox was the whole
%% story: queueing delay, 5s gen_server:call timeouts crashing
%% connection processes, and gigabytes of queued messages. That
%% was our code handicapping Erlang, not Erlang's ceiling.
%%
%% ETS layout (table beat_kv_store, key = first element):
%%   {kv, Key}      -> Value              (SET values, binary)
%%   {counter, Key} -> GCounter map       (INCR, beat_crdt)
%%   {orset, Key}   -> {Adds, Removes}    (ADDSET, beat_crdt)
%%
%% WAL entries (framed terms in per-shard wal-<I>.log files,
%% replayed on start; every term idempotent under re-replay over
%% a snapshot that already contains it):
%%   {set, Key, Value}
%%   {del, Key}
%%   {counter, Key, MergedMap}            (INCR + remote merge)
%%   {addset, Key, Member, Tag}
%%   {orset, Key, MergedAdds, MergedRemoves} (remote OR-Set merge)
-module(beat_kv).
-behaviour(gen_server).
-compile({no_auto_import, [get/1]}).

-export([start_link/1, get/1, set/2, del/1, incr/1, addset/2, hasset/2,
         apply_remote/1, snapshot/0, dump/0, get_node_id/0, node_id/1,
         valid_op/1, valid_token/1, valid_node_id/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, beat_kv_store).
-define(SNAPSHOT_INTERVAL_MS, 60000).
-define(DEFAULT_SHARDS, 32).

-record(state, {data_dir :: string(),
                snap_file :: string(),
                node_id :: binary(),
                shards :: [pid()]}).

%% ------------------------------------------------------------------
%% API
%% ------------------------------------------------------------------

start_link(DataDir) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, DataDir, []).

%% Reads: direct ETS in the caller, no process hop.
get(Key) ->
    case ets:lookup(?TABLE, {kv, Key}) of
        [{_, Value}] -> {ok, Value};
        [] -> not_found
    end.

hasset(Key, Member) ->
    case ets:lookup(?TABLE, {orset, Key}) of
        [{_, Set}] -> beat_crdt:orset_contains(Set, Member);
        [] -> false
    end.

%% Mutations: routed to the key's writer shard. Infinity timeout:
%% queueing is the backpressure (bounded by in-flight commands),
%% and the 5s default only converts overload into crashed
%% connection processes.
set(Key, Value) -> shard_call(Key, {set, Key, Value}).
del(Key) -> shard_call(Key, {del, Key}).
incr(Key) -> shard_call(Key, {incr, Key}).
addset(Key, Member) -> shard_call(Key, {addset, Key, Member}).

%% Apply an op received from a peer: WAL-log it, but do NOT
%% re-broadcast (gossip is a full mesh from the origin).
%% Schema-validated here as well as in beat_gossip (cheap, and a
%% malformed op must never crash a shard or this coordinator).
apply_remote(Op) ->
    case valid_op(Op) of
        true -> shard_call(element(2, Op), {apply_remote, Op});
        false -> {error, invalid_op}
    end.

%% ------------------------------------------------------------------
%% Remote-op schema validation
%%
%% The only ops a peer may apply. Keys/values/members obey the
%% client protocol's token rule (printable ASCII, 1-256 bytes);
%% CRDT payloads are bounded so one datagram/frame cannot force
%% unbounded ETS/WAL growth. The legacy {incr, Key, Node, Delta}
%% delta op is NOT accepted from the network: it is not
%% idempotent under re-delivery (counters travel as full maps).
%% ------------------------------------------------------------------

-define(MAX_I64, 9223372036854775807).
-define(MAX_COUNTER_ENTRIES, 1024).
-define(MAX_ORSET_MEMBERS, 4096).
-define(MAX_TAGS_PER_MEMBER, 1024).
-define(MAX_ORSET_TAGS, 16384).

valid_op({set, Key, Value}) ->
    valid_token(Key) andalso valid_token(Value);
valid_op({del, Key}) ->
    valid_token(Key);
valid_op({counter, Key, Map}) ->
    valid_token(Key) andalso valid_counter(Map);
valid_op({addset, Key, Member, Tag}) ->
    valid_token(Key) andalso valid_token(Member) andalso valid_tag(Tag);
valid_op({orset, Key, Adds, Removes}) ->
    valid_token(Key) andalso valid_orset(Adds, Removes);
valid_op(_Other) ->
    false.

valid_token(T) when is_binary(T), byte_size(T) >= 1, byte_size(T) =< 256 ->
    valid_bytes(T);
valid_token(_T) ->
    false.

%% Node ids are "node-<hex>" locally; accept any printable token.
valid_node_id(Id) -> valid_token(Id).

valid_bytes(<<>>) -> true;
valid_bytes(<<B, Rest/binary>>) when B >= 32, B =< 126 ->
    valid_bytes(Rest);
valid_bytes(_Bin) -> false.

valid_counter(Map) when is_map(Map), map_size(Map) =< ?MAX_COUNTER_ENTRIES ->
    maps:fold(fun(NodeId, V, Acc) ->
                      Acc andalso valid_node_id(NodeId)
                          andalso is_integer(V) andalso V >= 0
                          andalso V =< ?MAX_I64
              end, true, Map);
valid_counter(_Map) ->
    false.

valid_orset(Adds, Removes)
  when is_map(Adds), is_map(Removes),
       map_size(Adds) =< ?MAX_ORSET_MEMBERS,
       map_size(Removes) =< ?MAX_ORSET_TAGS ->
    case maps:fold(fun valid_adds_entry/3, {true, 0}, Adds) of
        {true, AddTags} ->
            AddTags + map_size(Removes) =< ?MAX_ORSET_TAGS andalso
                maps:fold(fun(Tag, V, Acc) ->
                                  Acc andalso V =:= true andalso valid_tag(Tag)
                          end, true, Removes);
        {false, _} ->
            false
    end;
valid_orset(_Adds, _Removes) ->
    false.

valid_adds_entry(Member, Tags, {Ok, Count}) ->
    case Ok andalso valid_token(Member) of
        false -> {false, Count};
        true ->
            case valid_tag_list(Tags, ?MAX_TAGS_PER_MEMBER) of
                {true, N} -> {true, Count + N};
                false -> {false, Count}
            end
    end.

%% Proper-list check with a bound (binary_to_term can produce
%% improper lists; lists:foreach/2 on one would crash the caller).
valid_tag_list([], _Left) -> {true, 0};
valid_tag_list([Tag | Rest], Left) when Left > 0 ->
    case valid_tag(Tag) of
        true ->
            case valid_tag_list(Rest, Left - 1) of
                {true, N} -> {true, N + 1};
                false -> false
            end;
        false -> false
    end;
valid_tag_list(_Other, _Left) -> false.

%% Tag = {NodeId, {WallClockMs, Unique}} (current) or the legacy
%% {NodeId, UniqueInteger} form.
valid_tag({NodeId, {Ms, Unique}}) ->
    valid_node_id(NodeId) andalso valid_i64_nonneg(Ms)
        andalso valid_i64_nonneg(Unique);
valid_tag({NodeId, Unique}) ->
    valid_node_id(NodeId) andalso valid_i64_nonneg(Unique);
valid_tag(_Tag) ->
    false.

valid_i64_nonneg(V) ->
    is_integer(V) andalso V >= 0 andalso V =< ?MAX_I64.

snapshot() -> gen_server:call(?MODULE, snapshot, infinity).

dump() -> build_dump().

get_node_id() -> persistent_term:get(beat_kv_node_id).

shard_call(Key, Req) ->
    N = persistent_term:get(beat_kv_shards),
    Shard = beat_kv_shard:name(erlang:phash2(Key, N) + 1),
    gen_server:call(Shard, Req, infinity).

%% Stable per-data-dir node id, persisted in <DataDir>/node.id.
%% Used as the G-Counter / OR-Set replica id; it must survive
%% restarts or counters would double-count after a restart.
node_id(DataDir) ->
    File = filename:join(DataDir, "node.id"),
    case file:read_file(File) of
        {ok, Bin} when byte_size(Bin) > 0 ->
            string:trim(Bin);
        _ ->
            Rand = crypto:strong_rand_bytes(8),
            Id = iolist_to_binary(io_lib:format("node-~s", [binary:encode_hex(Rand)])),
            ok = filelib:ensure_dir(File),
            ok = file:write_file(File, Id),
            Id
    end.

%% ------------------------------------------------------------------
%% Coordinator callbacks
%% ------------------------------------------------------------------

init(DataDir) ->
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    NodeId = node_id(DataDir),
    persistent_term:put(beat_kv_node_id, NodeId),
    _ = ets:new(?TABLE, [named_table, public, set,
                         {read_concurrency, true},
                         {write_concurrency, true},
                         {decentralized_counters, true}]),
    SnapFile = filename:join(DataDir, "snapshot.term"),
    ok = load_snapshot(SnapFile),
    N = application:get_env(beat_erlang, kv_shards, ?DEFAULT_SHARDS),
    %% Replay every shard WAL. A key always routes to the same
    %% shard, so per-file order is the only order that matters and
    %% files can replay in any sequence. (Changing kv_shards
    %% across restarts on existing data is unsupported.)
    lists:foreach(
      fun(I) -> ok = beat_kv_shard:replay_file(
                       beat_kv_shard:wal_file(DataDir, I),
                       fun apply_replay/1)
      end, lists:seq(1, N)),
    persistent_term:put(beat_kv_shards, N),
    Shards = [begin {ok, Pid} = beat_kv_shard:start_link(I, NodeId, DataDir),
                    Pid end
              || I <- lists:seq(1, N)],
    erlang:send_after(?SNAPSHOT_INTERVAL_MS, self(), snapshot),
    {ok, #state{data_dir = DataDir,
                snap_file = SnapFile, node_id = NodeId, shards = Shards}}.

handle_call(snapshot, _From, S) ->
    {reply, do_snapshot(S), S};
handle_call(_Req, _From, S) ->
    {reply, ok, S}.

handle_cast(_Msg, S) -> {noreply, S}.

handle_info(snapshot, S) ->
    _ = do_snapshot(S),
    erlang:send_after(?SNAPSHOT_INTERVAL_MS, self(), snapshot),
    {noreply, S};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, #state{shards = Shards}) ->
    %% Stop writers (each flushes its batch, datasyncs and closes
    %% its own WAL file on terminate).
    lists:foreach(fun(Pid) -> catch gen_server:stop(Pid) end, Shards),
    ok.

%% ------------------------------------------------------------------
%% Snapshot: pause writers, dump, rotate WAL, resume
%% ------------------------------------------------------------------

do_snapshot(S) ->
    ShardNames = [beat_kv_shard:name(I)
                  || I <- lists:seq(1, persistent_term:get(beat_kv_shards))],
    lists:foreach(fun(Name) -> ok = gen_server:call(Name, pause, infinity) end,
                  ShardNames),
    try
        %% One pass over ETS, not three tab2list scans.
        {Kv, Counters, OrSets} =
            ets:foldl(fun({{kv, K}, V}, {A, B, C}) -> {[{K, V} | A], B, C};
                         ({{counter, K}, M}, {A, B, C}) -> {A, [{K, M} | B], C};
                         ({{orset, K}, St}, {A, B, C}) -> {A, B, [{K, St} | C]}
                      end, {[], [], []}, ?TABLE),
        Term = #{kv => Kv, counters => Counters, orsets => OrSets},
        Tmp = S#state.snap_file ++ ".tmp",
        {ok, Fd} = file:open(Tmp, [write, raw, binary]),
        ok = file:write(Fd, term_to_binary(Term)),
        %% Sync BEFORE rename: a power loss must not leave a
        %% renamed-but-empty snapshot with the WALs rotated away.
        ok = file:sync(Fd),
        ok = file:close(Fd),
        ok = file:rename(Tmp, S#state.snap_file),
        %% Snapshot now holds everything: rotate every shard WAL.
        %% A crash before rotation replays the old WALs over the
        %% snapshot — safe, every WAL term is idempotent.
        lists:foreach(
          fun(Name) -> ok = gen_server:call(Name, rotate_wal, infinity) end,
          ShardNames),
        ok
    after
        lists:foreach(fun(Name) -> gen_server:cast(Name, resume) end, ShardNames)
    end.

build_dump() ->
    ets:foldl(fun({{kv, K}, V}, Acc) -> [{set, K, V} | Acc];
                 ({{counter, K}, M}, Acc) -> [{counter, K, M} | Acc];
                 ({{orset, K}, {A, R}}, Acc) -> [{orset, K, A, R} | Acc]
              end, [], ?TABLE).

%% ------------------------------------------------------------------
%% WAL replay / snapshot load (startup only, single-threaded)
%% ------------------------------------------------------------------

apply_replay({set, Key, Value}) ->
    ets:insert(?TABLE, {{kv, Key}, Value});
apply_replay({del, Key}) ->
    lists:foreach(fun(Type) -> ets:delete(?TABLE, {Type, Key}) end,
                  [kv, counter, orset]);
apply_replay({incr, Key, NodeId, Delta}) ->
    Counter = lookup_counter(Key),
    New = maps:update_with(NodeId, fun(V) -> V + Delta end, Delta, Counter),
    ets:insert(?TABLE, {{counter, Key}, New});
apply_replay({counter, Key, Map}) ->
    Merged = beat_crdt:gcounter_merge(lookup_counter(Key), Map),
    ets:insert(?TABLE, {{counter, Key}, Merged});
apply_replay({addset, Key, Member, Tag}) ->
    NewSet = beat_crdt:orset_add(lookup_orset(Key), Member, Tag),
    ets:insert(?TABLE, {{orset, Key}, NewSet});
apply_replay({orset, Key, Adds, Removes}) ->
    Merged = beat_crdt:orset_merge(lookup_orset(Key), {Adds, Removes}),
    ets:insert(?TABLE, {{orset, Key}, Merged}).

lookup_counter(Key) ->
    case ets:lookup(?TABLE, {counter, Key}) of
        [{_, Map}] -> Map;
        [] -> beat_crdt:gcounter_new()
    end.

lookup_orset(Key) ->
    case ets:lookup(?TABLE, {orset, Key}) of
        [{_, Set}] -> Set;
        [] -> beat_crdt:orset_new()
    end.

load_snapshot(SnapFile) ->
    case file:read_file(SnapFile) of
        {ok, Bin} ->
            %% [safe]: a snapshot file must not mint atoms or
            %% smuggle funs/pids/refs into the VM. Every atom in a
            %% legit snapshot (kv/counters/orsets/true) already
            %% exists in this loaded module.
            case (catch binary_to_term(Bin, [safe])) of
                #{kv := Kv, counters := Counters, orsets := OrSets} = Snap
                  when map_size(Snap) =:= 3 ->
                    case valid_snapshot(Kv, Counters, OrSets) of
                        true ->
                            lists:foreach(fun({K, V}) -> ets:insert(?TABLE, {{kv, K}, V}) end, Kv),
                            lists:foreach(fun({K, M}) -> ets:insert(?TABLE, {{counter, K}, M}) end, Counters),
                            lists:foreach(fun({K, S}) -> ets:insert(?TABLE, {{orset, K}, S}) end, OrSets),
                            ok;
                        false ->
                            error({snapshot_load_failed, invalid_snapshot})
                    end;
                _ ->
                    error({snapshot_load_failed, invalid_snapshot})
            end;
        {error, enoent} -> ok;
        {error, Reason} -> error({snapshot_load_failed, Reason})
    end.

valid_snapshot(Kv, Counters, OrSets) ->
    valid_entries(Kv, fun({K, V}) -> valid_token(K) andalso valid_token(V);
                         (_) -> false
                      end)
        andalso valid_entries(Counters,
                              fun({K, M}) -> valid_token(K) andalso valid_counter(M);
                                 (_) -> false
                              end)
        andalso valid_entries(OrSets,
                              fun({K, {A, R}}) -> valid_token(K) andalso valid_orset(A, R);
                                 (_) -> false
                              end).

%% Proper-list check (no size cap: a snapshot legitimately holds
%% every key) applying Pred to each entry.
valid_entries([], _Pred) -> true;
valid_entries([Entry | Rest], Pred) ->
    Pred(Entry) andalso valid_entries(Rest, Pred);
valid_entries(_Other, _Pred) -> false.
-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

tmpdir(Name) ->
    Dir = filename:join(["/tmp", "beat-kv-test-" ++ Name]),
    _ = os:cmd("rm -rf " ++ Dir),
    ok = filelib:ensure_dir(filename:join(Dir, "x")),
    Dir.

set_get_del_test() ->
    Dir = tmpdir("set-get-del"),
    {ok, _} = start_link(Dir),
    ?assertEqual(ok, set(<<"k1">>, <<"v1">>)),
    ?assertEqual({ok, <<"v1">>}, get(<<"k1">>)),
    ?assertEqual(not_found, get(<<"nope">>)),
    ?assertEqual(1, del(<<"k1">>)),
    ?assertEqual(not_found, get(<<"k1">>)),
    ?assertEqual(0, del(<<"k1">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

incr_test() ->
    Dir = tmpdir("incr"),
    {ok, _} = start_link(Dir),
    ?assertEqual(1, incr(<<"c">>)),
    ?assertEqual(2, incr(<<"c">>)),
    ?assertEqual(3, incr(<<"c">>)),
    ?assertEqual(1, del(<<"c">>)),
    ?assertEqual(1, incr(<<"c">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

orset_test() ->
    Dir = tmpdir("orset"),
    {ok, _} = start_link(Dir),
    ?assertEqual(false, hasset(<<"s">>, <<"m1">>)),
    ?assertEqual(ok, addset(<<"s">>, <<"m1">>)),
    ?assertEqual(true, hasset(<<"s">>, <<"m1">>)),
    ?assertEqual(false, hasset(<<"s">>, <<"m2">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

wal_replay_test() ->
    Dir = tmpdir("wal-replay"),
    {ok, _} = start_link(Dir),
    ?assertEqual(ok, set(<<"persist">>, <<"yes">>)),
    ?assertEqual(1, incr(<<"cnt">>)),
    ?assertEqual(2, incr(<<"cnt">>)),
    ?assertEqual(ok, addset(<<"s">>, <<"m">>)),
    ?assertEqual(ok, set(<<"gone">>, <<"x">>)),
    ?assertEqual(1, del(<<"gone">>)),
    ok = gen_server:stop(?MODULE),
    %% Restart: everything must come back from snapshot + WAL.
    {ok, _} = start_link(Dir),
    ?assertEqual({ok, <<"yes">>}, get(<<"persist">>)),
    ?assertEqual(3, incr(<<"cnt">>)),
    ?assertEqual(true, hasset(<<"s">>, <<"m">>)),
    ?assertEqual(not_found, get(<<"gone">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

snapshot_restore_test() ->
    Dir = tmpdir("snapshot"),
    {ok, _} = start_link(Dir),
    ?assertEqual(ok, set(<<"a">>, <<"1">>)),
    ?assertEqual(1, incr(<<"c">>)),
    ?assertEqual(ok, addset(<<"s">>, <<"m">>)),
    ?assertEqual(ok, snapshot()),
    ?assertEqual(ok, set(<<"b">>, <<"2">>)),
    ok = gen_server:stop(?MODULE),
    {ok, _} = start_link(Dir),
    ?assertEqual({ok, <<"1">>}, get(<<"a">>)),
    ?assertEqual({ok, <<"2">>}, get(<<"b">>)),
    ?assertEqual(2, incr(<<"c">>)),
    ?assertEqual(true, hasset(<<"s">>, <<"m">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

%% Kill -9 equivalent for the store process: no terminate/2, no
%% WAL close. The next start must replay the shard WALs (torn
%% tail ignored) and recover every logged op.
wal_repair_after_kill_test() ->
    Dir = tmpdir("wal-kill"),
    {ok, Pid} = start_link(Dir),
    unlink(Pid),
    ?assertEqual(ok, set(<<"k">>, <<"v">>)),
    ?assertEqual(1, incr(<<"c">>)),
    exit(Pid, kill),
    timer:sleep(200),
    {ok, _} = start_link(Dir),
    ?assertEqual({ok, <<"v">>}, get(<<"k">>)),
    ?assertEqual(2, incr(<<"c">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

remote_apply_test() ->
    Dir = tmpdir("remote"),
    {ok, _} = start_link(Dir),
    ?assertEqual(ok, apply_remote({set, <<"rk">>, <<"rv">>})),
    ?assertEqual({ok, <<"rv">>}, get(<<"rk">>)),
    ?assertEqual(ok, apply_remote({counter, <<"rc">>, #{<<"other-node">> => 5}})),
    ?assertEqual(6, incr(<<"rc">>)),
    %% Malformed / legacy-delta ops are dropped, never crash.
    ?assertEqual({error, invalid_op},
                 apply_remote({incr, <<"rc">>, <<"other-node">>, 5})),
    ?assertEqual({error, invalid_op}, apply_remote({set, <<1, 2>>, <<"v">>})),
    ?assertEqual({error, invalid_op}, apply_remote(not_an_op)),
    ?assertEqual({ok, <<"rv">>}, get(<<"rk">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).

valid_op_test() ->
    ?assert(valid_op({set, <<"k">>, <<"v">>})),
    ?assert(valid_op({del, <<"k">>})),
    ?assert(valid_op({counter, <<"c">>, #{<<"node-1">> => 3}})),
    ?assert(valid_op({addset, <<"s">>, <<"m">>, {<<"node-1">>, {100, 2}}})),
    ?assert(valid_op({orset, <<"s">>,
                      #{<<"m">> => [{<<"node-1">>, {100, 2}}]},
                      #{{<<"node-1">>, {100, 2}} => true}})),
    ?assertNot(valid_op({set, <<"k">>, binary:copy(<<"x">>, 257)})),
    ?assertNot(valid_op({set, <<>>, <<"v">>})),
    ?assertNot(valid_op({set, <<"k">>, <<0>>})),
    ?assertNot(valid_op({counter, <<"c">>, #{<<"n">> => -1}})),
    ?assertNot(valid_op({counter, <<"c">>, #{<<"n">> => 9223372036854775808}})),
    ?assertNot(valid_op({counter, <<"c">>, #{<<"n">> => 1.5}})),
    ?assertNot(valid_op({orset, <<"s">>, #{<<"m">> => improper_tail}, #{}})),
    ?assertNot(valid_op({orset, <<"s">>, #{}, #{{<<"n">>, 1} => false}})),
    ?assertNot(valid_op({addset, <<"s">>, <<"m">>, {<<"n">>, {-1, 2}}})),
    ?assertNot(valid_op({unknown, <<"k">>})),
    ?assertNot(valid_op([set, <<"k">>, <<"v">>])).

%% A torn WAL tail (SIGKILL mid-write) must be truncated at
%% replay: records appended after it on the next run have to
%% survive the run after that, not sit behind unreachable garbage.
wal_torn_tail_truncate_test() ->
    Dir = tmpdir("wal-torn"),
    {ok, _} = start_link(Dir),
    ?assertEqual(ok, set(<<"before">>, <<"1">>)),
    ok = gen_server:stop(?MODULE),
    %% Append a partial/garbage record to every shard WAL.
    {ok, Files} = file:list_dir(Dir),
    lists:foreach(
      fun(F) ->
              case filename:extension(F) of
                  ".log" ->
                      Path = filename:join(Dir, F),
                      {ok, Fd} = file:open(Path, [append, raw, binary]),
                      ok = file:write(Fd, <<1000:32, 42:32, "partial">>),
                      ok = file:close(Fd);
                  _ -> ok
              end
      end, Files),
    {ok, _} = start_link(Dir),
    ?assertEqual({ok, <<"1">>}, get(<<"before">>)),
    ?assertEqual(ok, set(<<"after">>, <<"2">>)),
    ok = gen_server:stop(?MODULE),
    {ok, _} = start_link(Dir),
    ?assertEqual({ok, <<"1">>}, get(<<"before">>)),
    ?assertEqual({ok, <<"2">>}, get(<<"after">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).
-endif.
