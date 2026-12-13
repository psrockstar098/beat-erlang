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
%% ETS layout (table beat_kv_store, key = first element; the
%% three namespaces coexist under one key -- DEL/EXPIRE act on
%% the whole key, every other command on its own namespace):
%%   {kv, Key}      -> Value              (SET values, binary)
%%   {counter, Key} -> {PMap, NMap}       (PN-Counter, beat_crdt;
%%                                         legacy G-Counter maps
%%                                         normalise on read)
%%   {orset, Key}   -> {Adds, Removes}    (ADDSET, beat_crdt)
%%   {hash, Key}    -> #{Field => Value}  (HSET family; values
%%                                         may be binary/large
%%                                         via HELLO 2)
%% Expiry deadlines live in a second table (beat_kv_expires):
%%   Key -> DeadlineMs (wall clock, so WAL/snapshot deadlines
%%   stay meaningful across restarts). Expiration is lazy: an
%%   expired key reads as absent everywhere and is dropped from
%%   snapshots/dumps; the next mutation on the key clears the
%%   stale namespaces first (see beat_kv_shard).
%%
%% WAL entries (framed terms in per-shard wal-<I>.log files,
%% replayed on start; every term idempotent under re-replay over
%% a snapshot that already contains it):
%%   {set, Key, Value}                    (also clears expiry)
%%   {del, Key}                           (all namespaces+expiry)
%%   {counter, Key, MergedMap}            (legacy G-Counter merge)
%%   {pncounter, Key, PMap, NMap}         (INCR/INCRBY/DECR merge)
%%   {addset, Key, Member, Tag}
%%   {orset, Key, MergedAdds, MergedRemoves} (DELSET + remote merge)
%%   {expire, Key, DeadlineMs}
%%   {hset, Key, Field, Value}            (absolute field value;
%%                                         HINCRBY logs its result)
%%   {hdel, Key, Field}
-module(beat_kv).
-behaviour(gen_server).
-compile({no_auto_import, [get/1]}).

-export([start_link/1, get/1, set/2, del/1, incr/1, incrby/2, decr/2,
         addset/2, hasset/2, delset/2, card/1, members/1,
         expire/2, ttl/1,
         hset/3, hget/2, hdel/2, hgetall/1, hlen/1, hincrby/3,
         apply_remote/1, snapshot/0, dump/0, get_node_id/0, node_id/1,
         valid_op/1, valid_token/1, valid_value/1, valid_node_id/1,
         valid_binary_value/1, v1_representable/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, beat_kv_store).
-define(EXP_TABLE, beat_kv_expires).
%% SET values / PUBLISH messages: printable ASCII, 1-4096 bytes
%% (keys/channels/members stay 1-256). See docs/protocol.md.
-define(MAX_VALUE_BYTES, 4096).
%% HELLO 2 values/messages: arbitrary bytes, 0..1 MiB.
-define(MAX_BINARY_VALUE_BYTES, 1048576).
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

%% Reads: direct ETS in the caller, no process hop. An expired
%% key reads as absent in every namespace (lazy expiration).
get(Key) ->
    case expired(Key) of
        true -> not_found;
        false ->
            case ets:lookup(?TABLE, {kv, Key}) of
                [{_, Value}] -> {ok, Value};
                [] -> not_found
            end
    end.

hasset(Key, Member) ->
    case expired(Key) of
        true -> false;
        false ->
            case ets:lookup(?TABLE, {orset, Key}) of
                [{_, Set}] -> beat_crdt:orset_contains(Set, Member);
                [] -> false
            end
    end.

card(Key) -> length(members(Key)).

%% Present set members, sorted bytewise ascending.
members(Key) ->
    case expired(Key) of
        true -> [];
        false ->
            case ets:lookup(?TABLE, {orset, Key}) of
                [{_, Set}] -> beat_crdt:orset_members(Set);
                [] -> []
            end
    end.

%% -2: no such key (or expired). -1: key exists, no expiry.
%% Otherwise whole seconds remaining, rounded up so a live key
%% never reports 0.
ttl(Key) ->
    case exists_any(Key) andalso not expired(Key) of
        false -> -2;
        true ->
            case ets:lookup(?EXP_TABLE, Key) of
                [] -> -1;
                [{_, DeadlineMs}] ->
                    Remaining = DeadlineMs - erlang:system_time(millisecond),
                    max(1, (Remaining + 999) div 1000)
            end
    end.

expired(Key) ->
    case ets:lookup(?EXP_TABLE, Key) of
        [{_, DeadlineMs}] ->
            DeadlineMs =< erlang:system_time(millisecond);
        [] -> false
    end.

exists_any(Key) ->
    lists:any(fun(Type) -> ets:member(?TABLE, {Type, Key}) end,
              [kv, counter, orset, hash]).

%% Hash reads: direct ETS like GET. hgetall returns flat
%% [{Field, Value}] sorted by field; hlen 0 when absent.
hget(Key, Field) ->
    case expired(Key) of
        true -> not_found;
        false ->
            case ets:lookup(?TABLE, {hash, Key}) of
                [{_, Map}] ->
                    case maps:find(Field, Map) of
                        {ok, Value} -> {ok, Value};
                        error -> not_found
                    end;
                [] -> not_found
            end
    end.

hgetall(Key) ->
    case expired(Key) of
        true -> [];
        false ->
            case ets:lookup(?TABLE, {hash, Key}) of
                [{_, Map}] -> lists:sort(maps:to_list(Map));
                [] -> []
            end
    end.

hlen(Key) ->
    case expired(Key) of
        true -> 0;
        false ->
            case ets:lookup(?TABLE, {hash, Key}) of
                [{_, Map}] -> map_size(Map);
                [] -> 0
            end
    end.

%% Mutations: routed to the key's writer shard. Infinity timeout:
%% queueing is the backpressure (bounded by in-flight commands),
%% and the 5s default only converts overload into crashed
%% connection processes.
set(Key, Value) -> shard_call(Key, {set, Key, Value}).
del(Key) -> shard_call(Key, {del, Key}).
incr(Key) -> shard_call(Key, {incr, Key}).
%% Signed delta; {error, overflow} if the result (or this node's
%% PN half) would leave signed-64-bit range. Nothing changes then.
incrby(Key, Delta) -> shard_call(Key, {incrby, Key, Delta}).
%% Delta is a non-negative magnitude (validated in beat_conn).
decr(Key, Delta) -> shard_call(Key, {incrby, Key, -Delta}).
addset(Key, Member) -> shard_call(Key, {addset, Key, Member}).
%% 1 if the member was present and removed, else 0.
delset(Key, Member) -> shard_call(Key, {delset, Key, Member}).
%% 1 if the key exists and the deadline was set (0 seconds =
%% delete immediately), else 0.
expire(Key, Seconds) -> shard_call(Key, {expire, Key, Seconds}).
%% 1 if the field is new, 0 if it existed.
hset(Key, Field, Value) -> shard_call(Key, {hset, Key, Field, Value}).
%% 1 if the field was present and removed, else 0.
hdel(Key, Field) -> shard_call(Key, {hdel, Key, Field}).
%% Exact new value; {error, not_integer | overflow} changes
%% nothing.
hincrby(Key, Field, Delta) ->
    shard_call(Key, {hincrby, Key, Field, Delta}).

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
    valid_token(Key) andalso valid_binary_value(Value);
valid_op({hset, Key, Field, Value}) ->
    valid_token(Key) andalso valid_token(Field)
        andalso valid_binary_value(Value);
valid_op({hdel, Key, Field}) ->
    valid_token(Key) andalso valid_token(Field);
valid_op({del, Key}) ->
    valid_token(Key);
valid_op({counter, Key, Map}) ->
    valid_token(Key) andalso valid_counter(Map);
valid_op({pncounter, Key, P, N}) ->
    valid_token(Key) andalso valid_counter(P) andalso valid_counter(N);
valid_op({expire, Key, DeadlineMs}) ->
    valid_token(Key) andalso valid_i64_nonneg(DeadlineMs);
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

%% Values/messages get the larger budget; same printable rule.
valid_value(V) when is_binary(V), byte_size(V) >= 1,
                    byte_size(V) =< ?MAX_VALUE_BYTES ->
    valid_bytes(V);
valid_value(_V) ->
    false.

%% HELLO 2 value: arbitrary bytes, 0..1 MiB (empty legal).
valid_binary_value(V) when is_binary(V),
                           byte_size(V) =< ?MAX_BINARY_VALUE_BYTES ->
    true;
valid_binary_value(_V) ->
    false.

%% Can a v1 line carry this value? (printable, 1-4096)
v1_representable(V) -> valid_value(V).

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
    _ = ets:new(?EXP_TABLE, [named_table, public, set,
                             {read_concurrency, true},
                             {write_concurrency, true}]),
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
        %% One pass over ETS, not three tab2list scans. Expired
        %% keys are dropped here (lazy expiration's cleanup point:
        %% the WAL rotation below then forgets them for good).
        {Kv, Counters, OrSets, Hashes} =
            ets:foldl(fun({{kv, K}, V}, {A, B, C, D}) ->
                              case expired(K) of
                                  true -> {A, B, C, D};
                                  false -> {[{K, V} | A], B, C, D}
                              end;
                         ({{counter, K}, M}, {A, B, C, D}) ->
                              case expired(K) of
                                  true -> {A, B, C, D};
                                  false -> {A, [{K, M} | B], C, D}
                              end;
                         ({{orset, K}, St}, {A, B, C, D}) ->
                              case expired(K) of
                                  true -> {A, B, C, D};
                                  false -> {A, B, [{K, St} | C], D}
                              end;
                         ({{hash, K}, M}, {A, B, C, D}) ->
                              case expired(K) of
                                  true -> {A, B, C, D};
                                  false -> {A, B, C, [{K, M} | D]}
                              end
                      end, {[], [], [], []}, ?TABLE),
        Now = erlang:system_time(millisecond),
        Expires = ets:foldl(fun({K, D}, Acc) when D > Now ->
                                    [{K, D} | Acc];
                               (_Past, Acc) -> Acc
                            end, [], ?EXP_TABLE),
        Term = #{kv => Kv, counters => Counters, orsets => OrSets,
                 expires => Expires, hashes => Hashes},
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
    Ops = ets:foldl(fun({{kv, K}, V}, Acc) ->
                            case expired(K) of
                                true -> Acc;
                                false -> [{set, K, V} | Acc]
                            end;
                       ({{counter, K}, M}, Acc) ->
                            case expired(K) of
                                true -> Acc;
                                false ->
                                    {P, N} = beat_crdt:pncounter_normalize(M),
                                    [{pncounter, K, P, N} | Acc]
                            end;
                       ({{orset, K}, {A, R}}, Acc) ->
                            case expired(K) of
                                true -> Acc;
                                false -> [{orset, K, A, R} | Acc]
                            end;
                       ({{hash, K}, M}, Acc) ->
                            case expired(K) of
                                true -> Acc;
                                false ->
                                    maps:fold(
                                      fun(F, V, A2) ->
                                              [{hset, K, F, V} | A2]
                                      end, Acc, M)
                            end
                    end, [], ?TABLE),
    %% Future deadlines travel too, so a peer holding the key
    %% expires it at the same wall-clock instant (clock skew and
    %% a peer that never saw the EXPIRE can still resurrect the
    %% key through anti-entropy -- documented in protocol.md).
    Now = erlang:system_time(millisecond),
    ets:foldl(fun({K, D}, Acc) when D > Now -> [{expire, K, D} | Acc];
                 (_Past, Acc) -> Acc
              end, Ops, ?EXP_TABLE).

%% ------------------------------------------------------------------
%% WAL replay / snapshot load (startup only, single-threaded)
%% ------------------------------------------------------------------

apply_replay({set, Key, Value}) ->
    %% SET clears any expiry, on replay exactly as live.
    ets:delete(?EXP_TABLE, Key),
    ets:insert(?TABLE, {{kv, Key}, Value});
apply_replay({del, Key}) ->
    ets:delete(?EXP_TABLE, Key),
    lists:foreach(fun(Type) -> ets:delete(?TABLE, {Type, Key}) end,
                  [kv, counter, orset, hash]);
apply_replay({hset, Key, Field, Value}) ->
    Map = case ets:lookup(?TABLE, {hash, Key}) of
              [{_, M}] -> M;
              [] -> #{}
          end,
    ets:insert(?TABLE, {{hash, Key}, maps:put(Field, Value, Map)});
apply_replay({hdel, Key, Field}) ->
    case ets:lookup(?TABLE, {hash, Key}) of
        [{_, M}] ->
            case maps:remove(Field, M) of
                Empty when map_size(Empty) =:= 0 ->
                    ets:delete(?TABLE, {hash, Key});
                Rest ->
                    ets:insert(?TABLE, {{hash, Key}, Rest})
            end;
        [] -> ok
    end;
apply_replay({incr, Key, NodeId, Delta}) ->
    {New, _Total} = beat_crdt:pncounter_add(lookup_counter(Key),
                                            NodeId, Delta),
    ets:insert(?TABLE, {{counter, Key}, New});
apply_replay({counter, Key, Map}) ->
    Merged = beat_crdt:pncounter_merge(lookup_counter(Key), Map),
    ets:insert(?TABLE, {{counter, Key}, Merged});
apply_replay({pncounter, Key, P, N}) ->
    Merged = beat_crdt:pncounter_merge(lookup_counter(Key), {P, N}),
    ets:insert(?TABLE, {{counter, Key}, Merged});
apply_replay({expire, Key, DeadlineMs}) ->
    ets:insert(?EXP_TABLE, {Key, DeadlineMs});
apply_replay({addset, Key, Member, Tag}) ->
    NewSet = beat_crdt:orset_add(lookup_orset(Key), Member, Tag),
    ets:insert(?TABLE, {{orset, Key}, NewSet});
apply_replay({orset, Key, Adds, Removes}) ->
    Merged = beat_crdt:orset_merge(lookup_orset(Key), {Adds, Removes}),
    ets:insert(?TABLE, {{orset, Key}, Merged}).

lookup_counter(Key) ->
    case ets:lookup(?TABLE, {counter, Key}) of
        [{_, Counter}] -> beat_crdt:pncounter_normalize(Counter);
        [] -> beat_crdt:pncounter_new()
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
                  when map_size(Snap) >= 3, map_size(Snap) =< 5 ->
                    %% 3-key snapshots predate expiry; 4-key carry
                    %% expires; 5-key carry hashes. Anything else
                    %% is not ours.
                    Expires = maps:get(expires, Snap, []),
                    Hashes = maps:get(hashes, Snap, []),
                    case valid_snapshot(Kv, Counters, OrSets, Expires,
                                        Hashes) of
                        true ->
                            lists:foreach(fun({K, V}) -> ets:insert(?TABLE, {{kv, K}, V}) end, Kv),
                            lists:foreach(fun({K, M}) -> ets:insert(?TABLE, {{counter, K}, beat_crdt:pncounter_normalize(M)}) end, Counters),
                            lists:foreach(fun({K, S}) -> ets:insert(?TABLE, {{orset, K}, S}) end, OrSets),
                            lists:foreach(fun({K, M}) -> ets:insert(?TABLE, {{hash, K}, M}) end, Hashes),
                            lists:foreach(fun({K, D}) -> ets:insert(?EXP_TABLE, {K, D}) end, Expires),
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

valid_snapshot(Kv, Counters, OrSets, Expires, Hashes) ->
    valid_entries(Kv, fun({K, V}) -> valid_token(K) andalso valid_binary_value(V);
                         (_) -> false
                      end)
        andalso valid_entries(Hashes,
                              fun({K, M}) when is_map(M) ->
                                      valid_token(K) andalso
                                      maps:fold(
                                        fun(F, V, Acc) ->
                                                Acc andalso valid_token(F)
                                                    andalso valid_binary_value(V)
                                        end, true, M);
                                 (_) -> false
                              end)
        andalso valid_entries(Counters,
                              fun({K, {P, N}}) ->
                                      valid_token(K) andalso
                                      valid_counter(P) andalso
                                      valid_counter(N);
                                 ({K, M}) ->
                                      %% legacy G-Counter map
                                      valid_token(K) andalso valid_counter(M);
                                 (_) -> false
                              end)
        andalso valid_entries(OrSets,
                              fun({K, {A, R}}) -> valid_token(K) andalso valid_orset(A, R);
                                 (_) -> false
                              end)
        andalso valid_entries(Expires,
                              fun({K, D}) ->
                                      valid_token(K) andalso
                                      valid_i64_nonneg(D);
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
    %% Values allow binary up to 1 MiB (HELLO 2); over is rejected.
    ?assert(valid_op({set, <<"k">>, binary:copy(<<"x">>, 4096)})),
    ?assert(valid_op({set, <<"k">>, <<0, 1, 255>>})),
    ?assert(valid_op({set, <<"k">>, <<>>})),
    ?assertNot(valid_op({set, <<"k">>,
                         binary:copy(<<"x">>, 1048577)})),
    ?assert(valid_op({pncounter, <<"c">>, #{<<"n">> => 3},
                      #{<<"n">> => 1}})),
    ?assertNot(valid_op({pncounter, <<"c">>, #{<<"n">> => -1}, #{}})),
    ?assert(valid_op({expire, <<"k">>, 1893456000000})),
    ?assertNot(valid_op({expire, <<"k">>, -1})),
    ?assertNot(valid_op({set, <<>>, <<"v">>})),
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

%% Parity commands: DELSET/CARD/MEMBERS, INCRBY/DECR (PN-Counter,
%% negative totals, overflow), EXPIRE/TTL (lazy expiry, SET clears,
%% 0 = immediate), larger values, and WAL persistence of all of it.
parity_test() ->
    Dir = tmpdir("parity"),
    {ok, _} = start_link(Dir),
    %% Sets.
    ?assertEqual(0, card(<<"s">>)),
    ?assertEqual([], members(<<"s">>)),
    ?assertEqual(0, delset(<<"s">>, <<"m1">>)),
    ok = addset(<<"s">>, <<"b">>),
    ok = addset(<<"s">>, <<"a">>),
    ok = addset(<<"s">>, <<"a">>),
    ?assertEqual(2, card(<<"s">>)),
    ?assertEqual([<<"a">>, <<"b">>], members(<<"s">>)),
    ?assertEqual(1, delset(<<"s">>, <<"a">>)),
    ?assertEqual(0, delset(<<"s">>, <<"a">>)),
    ?assertEqual(false, hasset(<<"s">>, <<"a">>)),
    ?assertEqual([<<"b">>], members(<<"s">>)),
    %% Re-add after remove wins (fresh OR-Set tag).
    ok = addset(<<"s">>, <<"a">>),
    ?assertEqual(true, hasset(<<"s">>, <<"a">>)),
    %% Counters: signed deltas, negative totals, DECR magnitude.
    ?assertEqual(10, incrby(<<"c">>, 10)),
    ?assertEqual(7, incrby(<<"c">>, -3)),
    ?assertEqual(5, decr(<<"c">>, 2)),
    ?assertEqual(-5, decr(<<"c">>, 10)),
    ?assertEqual(-4, incr(<<"c">>)),
    ?assertEqual(0, incrby(<<"zero">>, 0)),
    ?assertEqual(1, del(<<"zero">>)),
    %% Overflow: rejected, value unchanged.
    ?assertEqual(9223372036854775807,
                 incrby(<<"big">>, 9223372036854775807)),
    ?assertEqual({error, overflow}, incrby(<<"big">>, 1)),
    ?assertEqual({error, overflow}, incr(<<"big">>)),
    ?assertEqual(9223372036854775806, decr(<<"big">>, 1)),
    %% Larger values (4096) round-trip.
    Big = binary:copy(<<"v">>, 4096),
    ok = set(<<"bigval">>, Big),
    ?assertEqual({ok, Big}, get(<<"bigval">>)),
    %% Expiry: absent key, live key, SET clears, 0 deletes now.
    ?assertEqual(-2, ttl(<<"nope">>)),
    ?assertEqual(0, expire(<<"nope">>, 10)),
    ok = set(<<"temp">>, <<"x">>),
    ?assertEqual(-1, ttl(<<"temp">>)),
    ?assertEqual(1, expire(<<"temp">>, 100)),
    Ttl = ttl(<<"temp">>),
    ?assert(Ttl >= 99 andalso Ttl =< 100),
    ok = set(<<"temp">>, <<"y">>),
    ?assertEqual(-1, ttl(<<"temp">>)),
    ?assertEqual(1, expire(<<"temp">>, 0)),
    ?assertEqual(not_found, get(<<"temp">>)),
    ?assertEqual(-2, ttl(<<"temp">>)),
    %% Short expiry actually expires (lazy, all namespaces), and
    %% the next mutation starts fresh instead of resurrecting.
    ?assertEqual(3, incrby(<<"flash">>, 3)),
    ok = addset(<<"flash">>, <<"old">>),
    ?assertEqual(1, expire(<<"flash">>, 1)),
    timer:sleep(1100),
    ?assertEqual(-2, ttl(<<"flash">>)),
    ?assertEqual([], members(<<"flash">>)),
    ?assertEqual(0, del(<<"flash">>)),
    ?assertEqual(1, incr(<<"flash">>)),
    ok = addset(<<"flash">>, <<"new">>),
    ?assertEqual([<<"new">>], members(<<"flash">>)),
    %% Persistence: PN counter, set removal, live deadline and
    %% the big value all survive a restart (snapshot + WAL).
    ?assertEqual(1, expire(<<"bigval">>, 1000)),
    ok = snapshot(),
    ok = gen_server:stop(?MODULE),
    {ok, _} = start_link(Dir),
    ?assertEqual(-3, incr(<<"c">>)),
    ?assertEqual([<<"a">>, <<"b">>], members(<<"s">>)),
    ?assertEqual({ok, Big}, get(<<"bigval">>)),
    Ttl2 = ttl(<<"bigval">>),
    ?assert(Ttl2 > 900 andalso Ttl2 =< 1000),
    ok = gen_server:stop(?MODULE),
    _ = os:cmd("rm -rf " ++ Dir).
-endif.
