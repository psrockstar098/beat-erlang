%% @doc One KV writer shard. Mutations for a key always route to
%% the same shard (phash2), so per-key order is serial here while
%% different keys proceed in parallel across shards — the idiomatic
%% OTP answer to a single gen_server mailbox bottleneck.
%%
%% Group commit: mutations are computed against a small overlay
%% (so a batch sees its own earlier writes), buffered, and flushed
%% together: overlay applied to ETS, WAL terms appended with
%% disk_log:alog/2, ONE disk_log:sync/1, then every caller in the
%% batch is replied to. A reply therefore still means "the record
%% is in the OS kernel and survives a SIGKILL of the beam" —
%% exactly the Zig side's guarantee (write-to-kernel before reply,
%% fdatasync batched behind it). The batch flushes when it reaches
%% ?BATCH_MAX or when the mailbox drains (gen_server timeout 0),
%% so an idle single mutation pays one sync, same as before, and
%% under load the sync is amortised over the whole batch.
%%
%% Because ETS is only updated at flush, direct-ETS readers
%% (GET/HASSET in the connection process) never see a write before
%% it is durable; a concurrent GET may miss an unacknowledged SET,
%% which is linearizable.
-module(beat_kv_shard).
-behaviour(gen_server).

-export([start_link/2, name/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(TABLE, beat_kv_store).
-define(LOG, beat_wal).
-define(BATCH_MAX, 256).

-record(state, {node_id :: binary(),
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

start_link(I, NodeId) ->
    gen_server:start_link({local, name(I)}, ?MODULE, NodeId, []).

init(NodeId) ->
    {ok, #state{node_id = NodeId}}.

%% Snapshot coordination: pause flushes everything, then queues
%% mutations until resume, so the coordinator can dump ETS and
%% rotate the WAL without racing a writer.
handle_call(pause, _From, S) ->
    {reply, ok, flush(S#state{paused = true})};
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
    ok.

%% ------------------------------------------------------------------
%% Mutation computation against overlay + ETS
%% ------------------------------------------------------------------

enqueue(From, Req, S) ->
    case compute(Req, S) of
        {immediate, Reply, S2} ->
            gen_server:reply(From, Reply),
            case S2#state.batch_len of
                0 -> {noreply, S2, 0};
                _ -> {noreply, S2, 0}
            end;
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
compute({del, Key}, S) ->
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
compute({incr, Key}, S) ->
    Counter = current_counter(Key, S),
    {NewCounter, Total} = beat_crdt:gcounter_incr(Counter, S#state.node_id),
    Overlay = maps:put({counter, Key}, NewCounter, S#state.overlay),
    %% Replicate the FULL merged map (idempotent under re-delivery).
    {batched, Total, {incr, Key, S#state.node_id, 1},
     {counter, Key, NewCounter}, S#state{overlay = Overlay}};
compute({addset, Key0, Member0}, S) ->
    Key = binary:copy(Key0), Member = binary:copy(Member0),
    Tag = {S#state.node_id, erlang:unique_integer([monotonic, positive])},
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
    Counter = current_counter(Key, S),
    New = maps:update_with(NodeId, fun(V) -> V + Delta end, Delta, Counter),
    {{incr, Key, NodeId, Delta},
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
    %% ever see durable writes, and a crash between sync and ETS
    %% apply is recovered by replay (nobody was acked yet).
    lists:foreach(fun({_From, _Reply, WalTerm, _B}) ->
                          ok = disk_log:alog(?LOG, WalTerm)
                  end, Entries),
    case disk_log:sync(?LOG) of
        ok -> ok;
        {error, Reason} -> error({wal_sync_failed, Reason})
    end,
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
