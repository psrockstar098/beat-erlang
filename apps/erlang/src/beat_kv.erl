%% @doc KV store: a gen_server holding the data in ETS, with a
%% disk_log WAL (append on every mutation, replay on start) and
%% file-based snapshots (periodic every 60s + on demand).
%%
%% ETS layout (table beat_kv_store, key = first element):
%%   {kv, Key}      -> Value              (SET values, binary)
%%   {counter, Key} -> GCounter map       (INCR, beat_crdt)
%%   {orset, Key}   -> {Adds, Removes}    (ADDSET, beat_crdt)
%%
%% WAL entries (disk_log terms, replayed in order on start):
%%   {set, Key, Value}
%%   {del, Key}
%%   {incr, Key, NodeId, Delta}
%%   {counter, Key, MergedMap}            (remote counter merge)
%%   {addset, Key, Member, Tag}
%%   {orset, Key, MergedAdds, MergedRemoves} (remote OR-Set merge)
%%
%% Durability note: disk_log:log/2 does NOT write through to the file
%% immediately — it buffers, and the bytes only land ~2s later (proven
%% 2026-12-11: wal.log stayed 8 bytes for ~2s after a SET that had
%% already replied +OK, and a SIGKILL in that window lost the record).
%% So every mutation calls disk_log:sync/1 right after log/2: sync
%% flushes the buffer to the OS, which is what a SIGKILL of the beam
%% needs to survive. It is NOT fsync-per-write, so this still does
%% not claim to survive a full OS/power crash. disk_log:sync/1 also
%% runs on snapshot and on graceful shutdown.
-module(beat_kv).
-behaviour(gen_server).
-compile({no_auto_import, [get/1]}).

-export([start_link/1, get/1, set/2, del/1, incr/1, addset/2, hasset/2,
         apply_remote/1, snapshot/0, dump/0, get_node_id/0, node_id/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, beat_kv_store).
-define(LOG, beat_wal).
-define(SNAPSHOT_INTERVAL_MS, 60000).

-record(state, {data_dir :: string(),
                log_file :: string(),
                snap_file :: string(),
                node_id :: binary()}).

%% ------------------------------------------------------------------
%% API
%% ------------------------------------------------------------------

start_link(DataDir) ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, DataDir, []).

get(Key) -> gen_server:call(?MODULE, {get, Key}).
set(Key, Value) -> gen_server:call(?MODULE, {set, Key, Value}).
del(Key) -> gen_server:call(?MODULE, {del, Key}).
incr(Key) -> gen_server:call(?MODULE, {incr, Key}).
addset(Key, Member) -> gen_server:call(?MODULE, {addset, Key, Member}).
hasset(Key, Member) -> gen_server:call(?MODULE, {hasset, Key, Member}).

%% Apply an op received from a peer: WAL-log it, but do NOT
%% re-broadcast (gossip is a full mesh from the origin).
apply_remote(Op) -> gen_server:call(?MODULE, {apply_remote, Op}).

snapshot() -> gen_server:call(?MODULE, snapshot).
dump() -> gen_server:call(?MODULE, dump).
get_node_id() -> gen_server:call(?MODULE, get_node_id).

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
%% gen_server callbacks
%% ------------------------------------------------------------------

init(DataDir) ->
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    NodeId = node_id(DataDir),
    _ = ets:new(?TABLE, [named_table, public, set, {read_concurrency, true}]),
    LogFile = filename:join(DataDir, "wal.log"),
    SnapFile = filename:join(DataDir, "snapshot.term"),
    ok = load_snapshot(SnapFile),
    ok = open_log(LogFile),
    ok = replay_log(),
    erlang:send_after(?SNAPSHOT_INTERVAL_MS, self(), snapshot),
    {ok, #state{data_dir = DataDir, log_file = LogFile,
                snap_file = SnapFile, node_id = NodeId}}.

handle_call({get, Key}, _From, S) ->
    case ets:lookup(?TABLE, {kv, Key}) of
        [{_, Value}] -> {reply, {ok, Value}, S};
        [] -> {reply, not_found, S}
    end;
handle_call({set, Key, Value}, _From, S) ->
    ets:insert(?TABLE, {{kv, Key}, Value}),
    ok = wal({set, Key, Value}),
    beat_gossip:broadcast({set, Key, Value}),
    {reply, ok, S};
handle_call({del, Key}, _From, S) ->
    Found = delete_key(Key),
    case Found of
        true ->
            ok = wal({del, Key}),
            beat_gossip:broadcast({del, Key}),
            {reply, 1, S};
        false ->
            {reply, 0, S}
    end;
handle_call({incr, Key}, _From, S) ->
    Counter = lookup_counter(Key),
    {NewCounter, Total} = beat_crdt:gcounter_incr(Counter, S#state.node_id),
    ets:insert(?TABLE, {{counter, Key}, NewCounter}),
    ok = wal({incr, Key, S#state.node_id, 1}),
    %% Replicate the FULL merged map, not a delta: gossip can
    %% deliver the same op twice (or out of order), and the
    %% pointwise-max merge makes a full-map op idempotent while a
    %% delta would double-count.
    beat_gossip:broadcast({counter, Key, NewCounter}),
    {reply, Total, S};
handle_call({addset, Key, Member}, _From, S) ->
    Tag = {S#state.node_id, erlang:unique_integer([monotonic, positive])},
    OrSet = lookup_orset(Key),
    NewSet = beat_crdt:orset_add(OrSet, Member, Tag),
    ets:insert(?TABLE, {{orset, Key}, NewSet}),
    ok = wal({addset, Key, Member, Tag}),
    beat_gossip:broadcast({addset, Key, Member, Tag}),
    {reply, ok, S};
handle_call({hasset, Key, Member}, _From, S) ->
    {reply, beat_crdt:orset_contains(lookup_orset(Key), Member), S};
handle_call({apply_remote, Op}, _From, S) ->
    ok = apply_op(Op, true),
    {reply, ok, S};
handle_call(snapshot, _From, S) ->
    {reply, do_snapshot(S), S};
handle_call(dump, _From, S) ->
    {reply, build_dump(), S};
handle_call(get_node_id, _From, S) ->
    {reply, S#state.node_id, S}.

handle_cast(_Msg, S) -> {noreply, S}.

handle_info(snapshot, S) ->
    _ = do_snapshot(S),
    erlang:send_after(?SNAPSHOT_INTERVAL_MS, self(), snapshot),
    {noreply, S};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, _S) ->
    catch disk_log:sync(?LOG),
    catch disk_log:close(?LOG),
    ok.

%% ------------------------------------------------------------------
%% Internals
%% ------------------------------------------------------------------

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

%% Deletes all three types for a key. Returns true if anything existed.
delete_key(Key) ->
    lists:any(fun(Type) ->
                      case ets:take(?TABLE, {Type, Key}) of
                          [] -> false;
                          [_] -> true
                      end
              end, [kv, counter, orset]).

wal(Term) ->
    case disk_log:log(?LOG, Term) of
        ok ->
            %% log/2 buffers (~2s flush delay, proven 2026-12-11);
            %% sync/1 is what makes the record survive a SIGKILL.
            case disk_log:sync(?LOG) of
                ok -> ok;
                {error, Reason} -> error({wal_sync_failed, Reason})
            end;
        {error, Reason} -> error({wal_write_failed, Reason})
    end.

open_log(LogFile) ->
    %% After an unclean shutdown (SIGKILL) the log needs repair:
    %% disk_log:open then returns {repaired, Log, Recovered,
    %% BadBytes} instead of {ok, Log}. Both are a working log.
    case disk_log:open([{name, ?LOG},
                        {file, LogFile},
                        {type, halt},
                        {format, internal},
                        {repair, true}]) of
        {ok, _Log} -> ok;
        {repaired, _Log, _Recovered, _BadBytes} -> ok;
        {error, Reason} -> error({wal_open_failed, Reason})
    end.

%% Apply one WAL / gossip op. LogIt=true writes it to the WAL
%% (used for gossip ops and for replay=false paths); replay passes
%% false because the entry is already in the log.
apply_op({set, Key, Value}, LogIt) ->
    ets:insert(?TABLE, {{kv, Key}, Value}),
    maybe_log(LogIt, {set, Key, Value});
apply_op({del, Key}, LogIt) ->
    delete_key(Key),
    maybe_log(LogIt, {del, Key});
apply_op({incr, Key, NodeId, Delta}, LogIt) ->
    Counter = lookup_counter(Key),
    New = maps:update_with(NodeId, fun(V) -> V + Delta end, Delta, Counter),
    ets:insert(?TABLE, {{counter, Key}, New}),
    maybe_log(LogIt, {incr, Key, NodeId, Delta});
apply_op({counter, Key, Map}, LogIt) ->
    Merged = beat_crdt:gcounter_merge(lookup_counter(Key), Map),
    ets:insert(?TABLE, {{counter, Key}, Merged}),
    maybe_log(LogIt, {counter, Key, Merged});
apply_op({addset, Key, Member, Tag}, LogIt) ->
    NewSet = beat_crdt:orset_add(lookup_orset(Key), Member, Tag),
    ets:insert(?TABLE, {{orset, Key}, NewSet}),
    maybe_log(LogIt, {addset, Key, Member, Tag});
apply_op({orset, Key, Adds, Removes}, LogIt) ->
    Merged = beat_crdt:orset_merge(lookup_orset(Key), {Adds, Removes}),
    ets:insert(?TABLE, {{orset, Key}, Merged}),
    maybe_log(LogIt, {orset, Key, element(1, Merged), element(2, Merged)}).

maybe_log(true, Term) -> wal(Term);
maybe_log(false, _Term) -> ok.

replay_log() ->
    replay_chunk(start).

replay_chunk(Cont) ->
    case disk_log:chunk(?LOG, Cont) of
        eof -> ok;
        {error, Reason} -> error({wal_replay_failed, Reason});
        {NewCont, Terms} ->
            lists:foreach(fun(T) -> apply_op(T, false) end, Terms),
            replay_chunk(NewCont);
        {NewCont, Terms, _BadBytes} ->
            lists:foreach(fun(T) -> apply_op(T, false) end, Terms),
            replay_chunk(NewCont)
    end.

load_snapshot(SnapFile) ->
    case file:read_file(SnapFile) of
        {ok, Bin} ->
            #{kv := Kv, counters := Counters, orsets := OrSets} = binary_to_term(Bin),
            lists:foreach(fun({K, V}) -> ets:insert(?TABLE, {{kv, K}, V}) end, Kv),
            lists:foreach(fun({K, M}) -> ets:insert(?TABLE, {{counter, K}, M}) end, Counters),
            lists:foreach(fun({K, S}) -> ets:insert(?TABLE, {{orset, K}, S}) end, OrSets),
            ok;
        {error, enoent} -> ok;
        {error, Reason} -> error({snapshot_load_failed, Reason})
    end.

build_dump() ->
    Kv = [{set, K, V} || {{kv, K}, V} <- ets:tab2list(?TABLE)],
    Counters = [{counter, K, M} || {{counter, K}, M} <- ets:tab2list(?TABLE)],
    OrSets = [{orset, K, A, R} || {{orset, K}, {A, R}} <- ets:tab2list(?TABLE)],
    Kv ++ Counters ++ OrSets.

do_snapshot(S) ->
    Kv = [{K, V} || {{kv, K}, V} <- ets:tab2list(?TABLE)],
    Counters = [{K, M} || {{counter, K}, M} <- ets:tab2list(?TABLE)],
    OrSets = [{K, St} || {{orset, K}, St} <- ets:tab2list(?TABLE)],
    Term = #{kv => Kv, counters => Counters, orsets => OrSets},
    Tmp = S#state.snap_file ++ ".tmp",
    ok = file:write_file(Tmp, term_to_binary(Term)),
    ok = file:rename(Tmp, S#state.snap_file),
    %% Snapshot now holds everything: rotate the WAL away.
    ok = disk_log:sync(?LOG),
    ok = disk_log:close(?LOG),
    _ = file:delete(S#state.log_file),
    ok = open_log(S#state.log_file),
    ok.

%% ------------------------------------------------------------------
%% Tests
%% ------------------------------------------------------------------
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
%% disk_log:close. The next start must repair the WAL and still
%% recover every logged op (this is the SIGKILL-restart path).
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
    ?assertEqual(ok, apply_remote({incr, <<"rc">>, <<"other-node">>, 5})),
    ?assertEqual(6, incr(<<"rc">>)),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).
-endif.
