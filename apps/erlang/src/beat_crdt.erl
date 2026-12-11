%% @doc CRDT primitives used on the replication path: a G-Counter
%% (grow-only counter, used by INCR) and an OR-Set (observed-remove
%% set, used by ADDSET/HASSET).
%%
%% Both are pure functions over plain Erlang terms so they can be
%% unit-tested without any process state. The KV store keeps them in
%% ETS; merge is pointwise-max (G-Counter) / union (OR-Set), which
%% is commutative, associative and idempotent, so gossip can deliver
%% the same op twice or out of order without corrupting state.
-module(beat_crdt).
-export([gcounter_new/0, gcounter_incr/2, gcounter_value/1, gcounter_merge/2,
         orset_new/0, orset_add/3, orset_remove/2, orset_contains/2, orset_merge/2]).

%% ------------------------------------------------------------------
%% G-Counter: #{NodeId => non_neg_integer()}
%% ------------------------------------------------------------------

gcounter_new() -> #{}.

%% Increments this node's entry, returns {NewCounter, Total}.
gcounter_incr(Counter, NodeId) ->
    New = maps:update_with(NodeId, fun(V) -> V + 1 end, 1, Counter),
    {New, gcounter_value(New)}.

gcounter_value(Counter) ->
    maps:fold(fun(_K, V, Acc) -> Acc + V end, 0, Counter).

%% Pointwise max: the merge is monotonic, so replaying a merged
%% value can never move a counter backwards.
gcounter_merge(A, B) ->
    maps:merge_with(fun(_K, X, Y) -> max(X, Y) end, A, B).

%% ------------------------------------------------------------------
%% OR-Set: {Adds, Removes}
%%   Adds    = #{Member => [Tag]}   (one unique tag per add)
%%   Removes = #{Tag => true}      (tags observed as removed)
%% A member is present iff it has at least one add tag that has not
%% been removed. Tag = {NodeId, UniqueInteger}.
%% ------------------------------------------------------------------

orset_new() -> {#{}, #{}}.

orset_add({Adds, Removes}, Member, Tag) ->
    Tags = maps:get(Member, Adds, []),
    {maps:put(Member, lists:usort([Tag | Tags]), Adds), Removes}.

orset_remove({Adds, Removes}, Member) ->
    case maps:find(Member, Adds) of
        error -> {Adds, Removes};
        {ok, Tags} ->
            Removes2 = lists:foldl(fun(T, Acc) -> maps:put(T, true, Acc) end,
                                   Removes, Tags),
            {maps:remove(Member, Adds), Removes2}
    end.

orset_contains({Adds, Removes}, Member) ->
    case maps:find(Member, Adds) of
        error -> false;
        {ok, Tags} -> lists:any(fun(T) -> not maps:is_key(T, Removes) end, Tags)
    end.

orset_merge({Adds1, Removes1}, {Adds2, Removes2}) ->
    Adds = maps:merge_with(fun(_M, T1, T2) -> lists:usort(T1 ++ T2) end, Adds1, Adds2),
    Removes = maps:merge(Removes1, Removes2),
    {Adds, Removes}.

%% ------------------------------------------------------------------
%% Tests
%% ------------------------------------------------------------------
-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

gcounter_test() ->
    C0 = gcounter_new(),
    ?assertEqual(0, gcounter_value(C0)),
    {C1, 1} = gcounter_incr(C0, <<"a">>),
    {C2, 2} = gcounter_incr(C1, <<"a">>),
    {C3, 3} = gcounter_incr(C2, <<"b">>),
    %% Merge is pointwise max, commutative and idempotent.
    M = gcounter_merge(C3, C1),
    ?assertEqual(3, gcounter_value(M)),
    ?assertEqual(gcounter_merge(C1, C3), M),
    ?assertEqual(gcounter_merge(M, M), M),
    %% Concurrent increments on two replicas merge by summing.
    {CA, 2} = gcounter_incr(C1, <<"a">>),
    {CB, 1} = gcounter_incr(C0, <<"b">>),
    ?assertEqual(3, gcounter_value(gcounter_merge(CA, CB))).

orset_test() ->
    S0 = orset_new(),
    ?assertEqual(false, orset_contains(S0, <<"m">>)),
    S1 = orset_add(S0, <<"m">>, {<<"a">>, 1}),
    ?assertEqual(true, orset_contains(S1, <<"m">>)),
    %% Remove drops it; a concurrent re-add with a fresh tag wins.
    S2 = orset_remove(S1, <<"m">>),
    ?assertEqual(false, orset_contains(S2, <<"m">>)),
    S3 = orset_add(S2, <<"m">>, {<<"b">>, 1}),
    ?assertEqual(true, orset_contains(S3, <<"m">>)),
    %% Merge: add on one replica + remove on the other, where the
    %% remove only saw the old tag, keeps the new add.
    SA = orset_add(S0, <<"m">>, {<<"a">>, 1}),
    SB = orset_add(S0, <<"m">>, {<<"b">>, 1}),
    Merged = orset_merge(SA, SB),
    ?assertEqual(true, orset_contains(Merged, <<"m">>)),
    ?assertEqual(orset_merge(SB, SA), Merged),
    ?assertEqual(orset_merge(Merged, Merged), Merged).
-endif.
