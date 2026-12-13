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
         pncounter_new/0, pncounter_add/3, pncounter_value/1,
         pncounter_merge/2, pncounter_normalize/1,
         orset_new/0, orset_add/3, orset_remove/2, orset_contains/2,
         orset_merge/2, orset_members/1, orset_card/1]).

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
%% PN-Counter: {P, N}, each #{NodeId => non_neg_integer()}
%% Value = sum(P) - sum(N). A decrement grows this node's N entry,
%% so merge stays pointwise-max on both halves: commutative,
%% associative, idempotent, exactly like the G-Counter it replaces.
%% A plain signed integer (or a G-Counter with negative entries)
%% cannot merge: max() would resurrect decremented-away value.
%% Legacy G-Counter maps (pre-PN WAL/snapshot/gossip) normalise to
%% {Map, #{}}.
%% ------------------------------------------------------------------

pncounter_new() -> {#{}, #{}}.

pncounter_normalize({P, N}) when is_map(P), is_map(N) -> {P, N};
pncounter_normalize(Map) when is_map(Map) -> {Map, #{}}.

%% Add a signed delta to this node's half. Returns {New, Total}.
pncounter_add(Counter, NodeId, Delta) when Delta >= 0 ->
    {P, N} = pncounter_normalize(Counter),
    P2 = maps:update_with(NodeId, fun(V) -> V + Delta end, Delta, P),
    New = {P2, N},
    {New, pncounter_value(New)};
pncounter_add(Counter, NodeId, Delta) ->
    {P, N} = pncounter_normalize(Counter),
    Mag = -Delta,
    N2 = maps:update_with(NodeId, fun(V) -> V + Mag end, Mag, N),
    New = {P, N2},
    {New, pncounter_value(New)}.

pncounter_value(Counter) ->
    {P, N} = pncounter_normalize(Counter),
    gcounter_value(P) - gcounter_value(N).

pncounter_merge(A, B) ->
    {PA, NA} = pncounter_normalize(A),
    {PB, NB} = pncounter_normalize(B),
    {gcounter_merge(PA, PB), gcounter_merge(NA, NB)}.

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

%% Present members, sorted bytewise ascending (binary term order)
%% so MEMBERS replies are deterministic across replicas/lanes.
orset_members({Adds, Removes}) ->
    lists:sort([M || {M, Tags} <- maps:to_list(Adds),
                     lists:any(fun(T) -> not maps:is_key(T, Removes) end,
                               Tags)]).

orset_card(Set) -> length(orset_members(Set)).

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

pncounter_test() ->
    C0 = pncounter_new(),
    ?assertEqual(0, pncounter_value(C0)),
    {C1, 5} = pncounter_add(C0, <<"a">>, 5),
    {C2, 3} = pncounter_add(C1, <<"a">>, -2),
    {C3, -4} = pncounter_add(C2, <<"b">>, -7),
    %% Merge is pointwise max on both halves: idempotent, and a
    %% concurrent decrement on another replica is not resurrected.
    ?assertEqual(-4, pncounter_value(pncounter_merge(C3, C1))),
    ?assertEqual(pncounter_merge(C3, C3), C3),
    {CA, 6} = pncounter_add(C1, <<"a">>, 1),
    {CB, 2} = pncounter_add(C1, <<"b">>, -3),
    ?assertEqual(3, pncounter_value(pncounter_merge(CA, CB))),
    ?assertEqual(pncounter_merge(CA, CB), pncounter_merge(CB, CA)),
    %% Legacy G-Counter map normalises as the positive half.
    ?assertEqual(3, pncounter_value(#{<<"a">> => 3})),
    {Legacy, 2} = pncounter_add(#{<<"a">> => 3}, <<"a">>, -1),
    ?assertEqual({#{<<"a">> => 3}, #{<<"a">> => 1}}, Legacy).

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
    ?assertEqual(orset_merge(Merged, Merged), Merged),
    %% Members/card: present only, sorted, removed excluded.
    SM = orset_add(orset_add(orset_add(S0, <<"b">>, {<<"a">>, 2}),
                             <<"a">>, {<<"a">>, 3}),
                   <<"c">>, {<<"a">>, 4}),
    ?assertEqual([<<"a">>, <<"b">>, <<"c">>], orset_members(SM)),
    ?assertEqual(3, orset_card(SM)),
    SM2 = orset_remove(SM, <<"b">>),
    ?assertEqual([<<"a">>, <<"c">>], orset_members(SM2)),
    ?assertEqual(2, orset_card(SM2)),
    ?assertEqual([], orset_members(S0)),
    ?assertEqual(0, orset_card(S0)).
-endif.
