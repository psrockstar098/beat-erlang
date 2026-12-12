%% @doc One KV writer shard. Mutations for a key always route to
%% the same shard (phash2), so per-key order is serial here while
%% different keys proceed in parallel across shards — the idiomatic
%% OTP answer to a single gen_server mailbox bottleneck.
%%
%% WAL: each shard owns a raw append file (wal-<I>.log) of framed
%% records <<Len:32, Crc:32, term_to_binary(Term)>>. Group commit:
%% mutations are computed against a small overlay (so a batch sees
%% its own earlier writes), buffered, and flushed together: framed
%% records written with ONE file:write, overlay applied to ETS,
%% then every caller in the batch is replied to.
%%
%% Durability point — matched exactly to the Zig side
%% (zig/src/wal.zig, verified in source 2026-12-11): the write
%% reaches the OS kernel BEFORE the reply (an acknowledged write
%% survives SIGKILL of the beam), and fdatasync runs on a
%% background process every ~2ms, never on the serving path
%% (power-loss window ~2ms + one datasync). The previous design
%% used one shared disk_log with disk_log:sync per batch: stronger
%% than Zig (a handicap) and a single serialisation point for all
%% 32 shards. Per-shard files remove both.
%%
%% Because ETS is only updated at flush, direct-ETS readers
%% (GET/HASSET in the connection process) never see a write before
%% it is durable; a concurrent GET may miss an unacknowledged SET,
%% which is linearizable.
%%
%% WAL terms are idempotent under replay over a snapshot that
%% already contains them (crash between snapshot rename and WAL
%% rotation): counters log the full merged map {counter, Key, Map},
%% never a delta — a delta would double-count on re-replay.
-module(beat_kv_shard).
-behaviour(gen_server).

-export([start_link/3, name/1, wal_file/2, replay_file/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, beat_kv_store).
-define(BATCH_MAX, 256).
%% Background fdatasync cadence, same 2ms window as Zig's sync thread.
-define(SYNC_INTERVAL_MS, 2).
%% Sanity cap for one framed record during replay (torn-tail guard).
-define(MAX_RECORD_BYTES, 67108864).

-record(state, {node_id :: binary(),
                wal_path :: string(),
                wal_fd :: file:io_device(),
                syncer :: pid(),
                %% reversed [{From, Reply, WalTerm, BroadcastOp | none}]
                batch = [] :: list(),
                batch_len = 0 :: non_neg_integer(),
                %% {kv|counter|orset, Key} -> {value, V} | Map | Set | deleted
                overlay = #{} :: map(),
                paused = false :: boolean(),
                %% reversed [{From, Req}] queued while paused (snapshot)
                pending = [] :: list()}).

name(I) ->
    list_to_atom("beat_kv_shard_" ++ integer_to_list(I)).

wal_file(DataDir, I) ->
    filename:join(DataDir, "wal-" ++ integer_to_list(I) ++ ".log").

start_link(I, NodeId, DataDir) ->
    gen_server:start_link({local, name(I)}, ?MODULE, {NodeId, DataDir, I}, []).

init({NodeId, DataDir, I}) ->
    Path = wal_file(DataDir, I),
    case file:open(Path, [append, raw, binary]) of
        {ok, Fd} ->
            Syncer = spawn_link(fun() -> syncer_loop(Path) end),
            {ok, #state{node_id = NodeId, wal_path = Path,
                        wal_fd = Fd, syncer = Syncer}};
        {error, Reason} ->
            {stop, {wal_open_failed, Path, Reason}}
    end.

%% Snapshot coordination: pause flushes everything, then queues
%% mutations until resume, so the coordinator can dump ETS and
%% rotate the WALs without racing a writer.
handle_call(pause, _From, S) ->
    {reply, ok, flush(S#state{paused = true})};
handle_call(rotate_wal, _From, S) ->
    %% Called by the coordinator while paused, after the snapshot
    %% rename: the snapshot holds everything in this file, so the
    %% WAL starts over empty. The syncer must reopen too, or it
    %% would keep datasyncing the deleted inode.
    S1 = flush(S),
    ok = file:close(S1#state.wal_fd),
    _ = file:delete(S1#state.wal_path),
    case file:open(S1#state.wal_path, [append, raw, binary]) of
        {ok, Fd} ->
            Ref = make_ref(),
            S1#state.syncer ! {reopen, S1#state.wal_path, self(), Ref},
            receive {Ref, ok} -> ok
            after 5000 -> ok
            end,
            {reply, ok, S1#state{wal_fd = Fd}};
        {error, Reason} ->
            {stop, {wal_rotate_failed, Reason}, {error, Reason}, S1}
    end;
handle_call(Req, From, #state{paused = true, pending = P} = S) ->
    {noreply, S#state{pending = [{From, Req} | P]}};
handle_call(Req, From, S) ->
    enqueue(From, Req, S).

handle_cast(resume, #state{pending = P} = S) ->
    S1 = S#state{paused = false, pending = []},
    S2 = lists:foldl(fun({From, Req}, Acc) ->
                             {noreply, Acc2, _} = enqueue(From, Req, Acc),
                             Acc2
                     end, S1, lists:reverse(P)),
    case S2#state.batch_len of
        0 -> {noreply, S2};
        _ -> {noreply, S2, 0}
    end;
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(timeout, S) ->
    {noreply, flush(S)};
handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    _ = flush(S),
    catch file:datasync(S#state.wal_fd),
    catch file:close(S#state.wal_fd),
    S#state.syncer ! stop,
    ok.

%% ------------------------------------------------------------------
%% Background fdatasync (mirrors Zig's sync thread: every ~2ms
%% while writes are ahead of the last datasync, off the serving
%% path). Holds its OWN fd on the same path — fdatasync syncs the
%% file's data regardless of which fd issues it.
%% ------------------------------------------------------------------

syncer_loop(Path) ->
    case file:open(Path, [append, raw, binary]) of
        {ok, Fd} -> syncer_wait(Fd, Path);
        {error, _} ->
            %% WAL path not openable right now (rotation race):
            %% retry shortly instead of dying linked to the shard.
            timer:sleep(100),
            syncer_loop(Path)
    end.

syncer_wait(Fd, Path) ->
    receive
        sync_needed ->
            %% Coalesce a burst of flushes into one datasync per
            %% interval, same batching window as Zig.
            timer:sleep(?SYNC_INTERVAL_MS),
            drain_sync_needed(),
            _ = file:datasync(Fd),
            syncer_wait(Fd, Path);
        {reopen, NewPath, From, Ref} ->
            catch file:close(Fd),
            From ! {Ref, ok},
            syncer_loop(NewPath);
        stop ->
            catch file:datasync(Fd),
            catch file:close(Fd),
            ok
    end.

drain_sync_needed() ->
    receive sync_needed -> drain_sync_needed()
    after 0 -> ok
    end.

%% ------------------------------------------------------------------
%% WAL framing + replay
%% ------------------------------------------------------------------

frame(Term) ->
    Bin = term_to_binary(Term),
    [<<(byte_size(Bin)):32/unsigned, (erlang:crc32(Bin)):32/unsigned>>, Bin].

%% Replay one shard WAL, applying each intact record with Fun.
%% Stops at a torn/corrupt tail (SIGKILL mid-write): every
%% complete record before it is intact, the partial last record
%% was never acknowledged (its reply never left, because the
%% write precedes the reply). The tail is then TRUNCATED to the
%% last good offset before the shard opens the file for append --
%% otherwise new records would land behind unreachable garbage
%% and be lost on the next replay.
replay_file(Path, Fun) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            Good = replay_records(Bin, Fun, 0),
            case Good < byte_size(Bin) of
                true -> truncate_wal(Path, Good);
                false -> ok
            end;
        {error, enoent} -> ok;
        {error, Reason} -> error({wal_replay_failed, Path, Reason})
    end.

%% Returns the offset just past the last intact record.
replay_records(<<Len:32/unsigned, Crc:32/unsigned, Rest/binary>>, Fun, Offset)
  when Len =< ?MAX_RECORD_BYTES, byte_size(Rest) >= Len ->
    <<Bin:Len/binary, Tail/binary>> = Rest,
    case erlang:crc32(Bin) =:= Crc of
        true ->
            %% [safe]: WAL bytes must not mint atoms or smuggle
            %% funs/pids/refs. Every atom in a legit record
            %% already exists in the loaded beat_kv module.
            case (catch binary_to_term(Bin, [safe])) of
                {'EXIT', _} ->
                    Offset;
                Term ->
                    case valid_wal_term(Term) of
                        true ->
                            Fun(Term),
                            replay_records(Tail, Fun, Offset + 8 + Len);
                        false ->
                            Offset
                    end
            end;
        false ->
            Offset
    end;
replay_records(_TornTail, _Fun, Offset) ->
    Offset.

%% Remote ops plus the legacy local {incr, Key, Node, Delta}
%% record (no longer written; replayed for old data dirs).
valid_wal_term({incr, Key, NodeId, Delta}) ->
    beat_kv:valid_token(Key) andalso beat_kv:valid_node_id(NodeId)
        andalso is_integer(Delta) andalso Delta >= 0
        andalso Delta =< 9223372036854775807;
valid_wal_term(Term) ->
    beat_kv:valid_op(Term).

truncate_wal(Path, Offset) ->
    case file:open(Path, [read, write, raw, binary]) of
        {ok, Fd} ->
            Result = case file:position(Fd, {bof, Offset}) of
                         {ok, Offset} ->
                             case file:truncate(Fd) of
                                 ok -> file:sync(Fd);
                                 {error, R1} -> {error, R1}
                             end;
                         {error, R2} -> {error, R2}
                     end,
            ok = file:close(Fd),
            case Result of
                ok -> ok;
                {error, Reason} -> error({wal_truncate_failed, Path, Reason})
            end;
        {error, Reason} ->
            error({wal_truncate_failed, Path, Reason})
    end.

%% ------------------------------------------------------------------
%% Mutation computation against overlay + ETS
%% ------------------------------------------------------------------

enqueue(From, Req, S) ->
    case compute(Req, S) of
        {immediate, Reply, S2} ->
            gen_server:reply(From, Reply),
            {noreply, S2, 0};
        {batched, Reply, WalTerm, Broadcast, S2} ->
            Batch = [{From, Reply, WalTerm, Broadcast} | S2#state.batch],
            Len = S2#state.batch_len + 1,
            S3 = S2#state{batch = Batch, batch_len = Len},
            case Len >= ?BATCH_MAX of
                true -> {noreply, flush(S3), 0};
                false -> {noreply, S3, 0}
            end
    end.

compute({set, Key0, Value0}, S) ->
    Key = binary:copy(Key0), Value = binary:copy(Value0),
    Overlay = maps:put({kv, Key}, {value, Value}, S#state.overlay),
    {batched, ok, {set, Key, Value}, {set, Key, Value},
     S#state{overlay = Overlay}};
compute({del, Key0}, S) ->
    Key = binary:copy(Key0),
    case exists(Key, S) of
        false ->
            %% Nothing to log; ETS/overlay order already decides
            %% this, and a later SET on this shard WAL-logs after
            %% any earlier one, so an immediate reply is safe.
            {immediate, 0, S};
        true ->
            Overlay = lists:foldl(
                        fun(Type, Acc) -> maps:put({Type, Key}, deleted, Acc) end,
                        S#state.overlay, [kv, counter, orset]),
            {batched, 1, {del, Key}, {del, Key}, S#state{overlay = Overlay}}
    end;
compute({incr, Key0}, S) ->
    Key = binary:copy(Key0),
    Counter = current_counter(Key, S),
    {NewCounter, Total} = beat_crdt:gcounter_incr(Counter, S#state.node_id),
    Overlay = maps:put({counter, Key}, NewCounter, S#state.overlay),
    %% Log + replicate the FULL merged map: idempotent under WAL
    %% re-replay over a snapshot and under gossip re-delivery.
    %% (Logging {incr, Key, Node, 1} double-counted counters when
    %% a crash landed between snapshot rename and WAL rotation.)
    {batched, Total, {counter, Key, NewCounter},
     {counter, Key, NewCounter}, S#state{overlay = Overlay}};
compute({addset, Key0, Member0}, S) ->
    Key = binary:copy(Key0), Member = binary:copy(Member0),
    %% Tag seed includes wall-clock ms: unique_integer alone resets
    %% on VM restart, and a reused tag that a peer already removed
    %% would make the fresh add born-removed.
    Tag = {S#state.node_id,
           {erlang:system_time(millisecond),
            erlang:unique_integer([monotonic, positive])}},
    NewSet = beat_crdt:orset_add(current_orset(Key, S), Member, Tag),
    Overlay = maps:put({orset, Key}, NewSet, S#state.overlay),
    {batched, ok, {addset, Key, Member, Tag}, {addset, Key, Member, Tag},
     S#state{overlay = Overlay}};
compute({apply_remote, Op}, S) ->
    {WalTerm, Overlay} = apply_remote_op(Op, S),
    {batched, ok, WalTerm, none, S#state{overlay = Overlay}}.

apply_remote_op({set, Key, Value}, S) ->
    {{set, Key, Value},
     maps:put({kv, Key}, {value, Value}, S#state.overlay)};
apply_remote_op({del, Key}, S) ->
    Overlay = lists:foldl(
                fun(Type, Acc) -> maps:put({Type, Key}, deleted, Acc) end,
                S#state.overlay, [kv, counter, orset]),
    {{del, Key}, Overlay};
apply_remote_op({incr, Key, NodeId, Delta}, S) ->
    %% Legacy delta op (no longer produced locally; gossip sends
    %% full counter maps). Logged as the merged map, like local INCR.
    Counter = current_counter(Key, S),
    New = maps:update_with(NodeId, fun(V) -> V + Delta end, Delta, Counter),
    {{counter, Key, New},
     maps:put({counter, Key}, New, S#state.overlay)};
apply_remote_op({counter, Key, Map}, S) ->
    Merged = beat_crdt:gcounter_merge(current_counter(Key, S), Map),
    {{counter, Key, Merged},
     maps:put({counter, Key}, Merged, S#state.overlay)};
apply_remote_op({addset, Key, Member, Tag}, S) ->
    NewSet = beat_crdt:orset_add(current_orset(Key, S), Member, Tag),
    {{addset, Key, Member, Tag},
     maps:put({orset, Key}, NewSet, S#state.overlay)};
apply_remote_op({orset, Key, Adds, Removes}, S) ->
    Merged = beat_crdt:orset_merge(current_orset(Key, S), {Adds, Removes}),
    {{orset, Key, element(1, Merged), element(2, Merged)},
     maps:put({orset, Key}, Merged, S#state.overlay)}.

exists(Key, S) ->
    lists:any(fun(Type) ->
                      case maps:find({Type, Key}, S#state.overlay) of
                          {ok, deleted} -> false;
                          {ok, _} -> true;
                          error -> ets:member(?TABLE, {Type, Key})
                      end
              end, [kv, counter, orset]).

current_counter(Key, S) ->
    case maps:find({counter, Key}, S#state.overlay) of
        {ok, deleted} -> beat_crdt:gcounter_new();
        {ok, Map} -> Map;
        error ->
            case ets:lookup(?TABLE, {counter, Key}) of
                [{_, Map}] -> Map;
                [] -> beat_crdt:gcounter_new()
            end
    end.

current_orset(Key, S) ->
    case maps:find({orset, Key}, S#state.overlay) of
        {ok, deleted} -> beat_crdt:orset_new();
        {ok, Set} -> Set;
        error ->
            case ets:lookup(?TABLE, {orset, Key}) of
                [{_, Set}] -> Set;
                [] -> beat_crdt:orset_new()
            end
    end.

%% ------------------------------------------------------------------
%% Group-commit flush
%% ------------------------------------------------------------------

flush(#state{batch_len = 0} = S) ->
    S;
flush(S) ->
    Entries = lists:reverse(S#state.batch),
    %% WAL first, then ETS, then replies: direct-ETS readers only
    %% ever see durable writes, and a crash between write and ETS
    %% apply is recovered by replay (nobody was acked yet). The
    %% file:write completing is the durability point (kernel);
    %% fdatasync follows on the syncer within ~2ms, exactly the
    %% Zig policy.
    IoData = [frame(WalTerm) || {_From, _Reply, WalTerm, _B} <- Entries],
    case file:write(S#state.wal_fd, IoData) of
        ok -> ok;
        {error, Reason} -> error({wal_write_failed, Reason})
    end,
    S#state.syncer ! sync_needed,
    maps:foreach(fun apply_overlay/2, S#state.overlay),
    lists:foreach(fun({From, Reply, _W, Broadcast}) ->
                          gen_server:reply(From, Reply),
                          case Broadcast of
                              none -> ok;
                              Op -> beat_gossip:broadcast(Op)
                          end
                  end, Entries),
    S#state{batch = [], batch_len = 0, overlay = #{}}.

apply_overlay({Type, Key}, deleted) ->
    ets:delete(?TABLE, {Type, Key});
apply_overlay({kv, Key}, {value, Value}) ->
    ets:insert(?TABLE, {{kv, Key}, Value});
apply_overlay({Type, Key}, Term) ->
    ets:insert(?TABLE, {{Type, Key}, Term}).
