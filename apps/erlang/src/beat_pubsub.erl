%% @doc Publish/subscribe registry (PUBLISH/SUBSCRIBE/
%% PSUBSCRIBE/UNSUBSCRIBE/PUNSUBSCRIBE/CHANNELS).
%%
%% One gen_server holding Channel -> #{Pid => true} and
%% Pattern -> #{Pid => true}. Subscribers are connection
%% actors; a monitor per subscriber pid (not per channel)
%% removes every subscription when the connection dies for any
%% reason (QUIT, CRASH, socket error), so there is no leak
%% path. Explicit UNSUBSCRIBE removes one entry.
%%
%% Delivery is fire-and-forget into each subscriber's mailbox
%% as {beat_pubsub, Channel, Msg} (concrete channel, even for
%% pattern subscribers; one copy per pid even when an exact
%% and a pattern subscription both match): at-most-once, no
%% persistence. publish/2 returns how many LOCAL subscribers
%% the message was queued to and forwards to peers via
%% beat_gossip (messages over 49152 bytes stay local);
%% publish_local/2 is the peer-forwarded path and never
%% re-forwards (gossip owns dedupe). A subscriber that does
%% not read lets its mailbox grow; the connection actor sends
%% to its socket synchronously, so a stalled client backs up
%% only its own mailbox, never the publisher or others.
%%
%% CHANNELS merges local exact-subscription channels with
%% peers' announced sets (beat_gossip SUBS, ~5s cadence);
%% an announced set expires 15s after its last announcement.
-module(beat_pubsub).
-behaviour(gen_server).

-export([start_link/0, subscribe/2, subscribe_pattern/2,
         unsubscribe/2, unsubscribe_pattern/2,
         publish/2, publish_local/2, channels/1, local_channels/0,
         announce_remote/2, glob_match/2, valid_pattern/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-define(MAX_FORWARDED_MSG, 49152).
-define(REMOTE_EXPIRY_MS, 15000).

-record(state, {channels = #{} :: #{binary() => #{pid() => true}},
                patterns = #{} :: #{binary() => #{pid() => true}},
                monitors = #{} :: #{pid() => reference()},
                %% NodeId -> {Channels, ExpiryMonotonicMs}
                remote = #{} :: #{binary() => {[binary()], integer()}}}).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Idempotent: subscribing twice to one channel/pattern is one
%% subscription. Returns this pid's total subscription count
%% (exact + pattern).
subscribe(Channel, Pid) ->
    gen_server:call(?MODULE, {subscribe, channels, Channel, Pid}, infinity).

subscribe_pattern(Pattern, Pid) ->
    gen_server:call(?MODULE, {subscribe, patterns, Pattern, Pid}, infinity).

unsubscribe(Channel, Pid) ->
    gen_server:call(?MODULE, {unsubscribe, channels, Channel, Pid}, infinity).

unsubscribe_pattern(Pattern, Pid) ->
    gen_server:call(?MODULE, {unsubscribe, patterns, Pattern, Pid}, infinity).

%% Queue Msg to every current local subscriber (exact +
%% pattern matches, one copy per pid), then forward to peers.
%% Returns the LOCAL count queued to (0 when nobody listens,
%% or when the registry is not running).
publish(Channel, Msg) ->
    Count = publish_local(Channel, Msg),
    case byte_size(Msg) =< ?MAX_FORWARDED_MSG of
        true -> beat_gossip:publish_forward(Channel, Msg);
        false -> ok
    end,
    Count.

publish_local(Channel, Msg) ->
    case whereis(?MODULE) of
        undefined -> 0;
        _Pid ->
            try gen_server:call(?MODULE, {publish, Channel, Msg}, infinity)
            catch exit:_ -> 0
            end
    end.

%% Sorted distinct channels with >= 1 exact subscriber, local
%% plus peers' unexpired announcements, optionally glob-
%% filtered. Pattern subscriptions do not create channels.
channels(Pattern) ->
    case whereis(?MODULE) of
        undefined -> [];
        _Pid ->
            try gen_server:call(?MODULE, {channels, Pattern}, infinity)
            catch exit:_ -> []
            end
    end.

%% This node's exact-subscription channels (for gossip SUBS).
local_channels() ->
    case whereis(?MODULE) of
        undefined -> [];
        _Pid ->
            try gen_server:call(?MODULE, local_channels, infinity)
            catch exit:_ -> []
            end
    end.

%% Replace a peer's announced channel set (gossip SUBS).
announce_remote(NodeId, Channels) ->
    case whereis(?MODULE) of
        undefined -> ok;
        _Pid -> gen_server:cast(?MODULE, {announce_remote, NodeId, Channels})
    end.

init([]) ->
    {ok, #state{}}.

handle_call({subscribe, Kind, Name, Pid}, _From, S) ->
    S1 = ensure_monitor(Pid, S),
    Map = maps:get(Kind, state_maps(S1)),
    Subs = maps:get(Name, Map, #{}),
    Map2 = maps:put(Name, maps:put(Pid, true, Subs), Map),
    S2 = put_map(Kind, Map2, S1),
    {reply, {ok, sub_count(Pid, S2)}, S2};
handle_call({unsubscribe, Kind, Name, Pid}, _From, S) ->
    Map = maps:get(Kind, state_maps(S)),
    Map2 = case maps:find(Name, Map) of
               error -> Map;
               {ok, Subs} ->
                   case maps:remove(Pid, Subs) of
                       Empty when map_size(Empty) =:= 0 ->
                           maps:remove(Name, Map);
                       Rest -> maps:put(Name, Rest, Map)
                   end
           end,
    S2 = put_map(Kind, Map2, S),
    {reply, {ok, sub_count(Pid, S2)}, S2};
handle_call({publish, Channel, Msg}, _From, S) ->
    Exact = maps:get(Channel, S#state.channels, #{}),
    Pids = maps:fold(
             fun(Pattern, Subs, Acc) ->
                     case glob_match(Pattern, Channel) of
                         true -> maps:merge(Acc, Subs);
                         false -> Acc
                     end
             end, Exact, S#state.patterns),
    maps:foreach(fun(Pid, true) -> Pid ! {beat_pubsub, Channel, Msg} end,
                 Pids),
    {reply, map_size(Pids), S};
handle_call({channels, Pattern}, _From, S) ->
    Now = erlang:monotonic_time(millisecond),
    Local = maps:keys(S#state.channels),
    Remote = maps:fold(
               fun(_Node, {Chans, Expiry}, Acc) when Expiry > Now ->
                       Chans ++ Acc;
                  (_Node, _Expired, Acc) -> Acc
               end, [], S#state.remote),
    All = lists:usort(Local ++ Remote),
    Filtered = case Pattern of
                   none -> All;
                   _ -> [C || C <- All, glob_match(Pattern, C)]
               end,
    {reply, Filtered, S};
handle_call(local_channels, _From, S) ->
    {reply, lists:sort(maps:keys(S#state.channels)), S};
handle_call(_Req, _From, S) ->
    {reply, ok, S}.

handle_cast({announce_remote, NodeId, Channels}, S) ->
    Expiry = erlang:monotonic_time(millisecond) + ?REMOTE_EXPIRY_MS,
    {noreply, S#state{remote = maps:put(NodeId, {Channels, Expiry},
                                         S#state.remote)}};
handle_cast(_Msg, S) -> {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, S) ->
    Drop = fun(Map) ->
                   maps:fold(
                     fun(Name, Subs, Acc) ->
                             case maps:remove(Pid, Subs) of
                                 Empty when map_size(Empty) =:= 0 -> Acc;
                                 Rest -> maps:put(Name, Rest, Acc)
                             end
                     end, #{}, Map)
           end,
    {noreply, S#state{channels = Drop(S#state.channels),
                      patterns = Drop(S#state.patterns),
                      monitors = maps:remove(Pid, S#state.monitors)}};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, _S) -> ok.

state_maps(S) ->
    #{channels => S#state.channels, patterns => S#state.patterns}.

put_map(channels, Map, S) -> S#state{channels = Map};
put_map(patterns, Map, S) -> S#state{patterns = Map}.

sub_count(Pid, S) ->
    CountIn = fun(Map) ->
                      maps:fold(fun(_Name, Subs, Acc) ->
                                        case maps:is_key(Pid, Subs) of
                                            true -> Acc + 1;
                                            false -> Acc
                                        end
                                end, 0, Map)
              end,
    CountIn(S#state.channels) + CountIn(S#state.patterns).

ensure_monitor(Pid, S) ->
    case maps:is_key(Pid, S#state.monitors) of
        true -> S;
        false ->
            Ref = erlang:monitor(process, Pid),
            S#state{monitors = maps:put(Pid, Ref, S#state.monitors)}
    end.

%% ------------------------------------------------------------------
%% Glob matching (docs/protocol.md): * ? [abc] [a-z] [^abc] \
%% escape. Iterative star backtracking, no exponential blowup.
%% ------------------------------------------------------------------

valid_pattern(<<>>) -> false;
valid_pattern(Pattern) -> valid_pattern_chars(Pattern).

valid_pattern_chars(<<>>) -> true;
valid_pattern_chars(<<"\\">>) -> false;
valid_pattern_chars(<<"\\", _C, Rest/binary>>) ->
    valid_pattern_chars(Rest);
valid_pattern_chars(<<"[", Rest/binary>>) ->
    case scan_class(Rest) of
        {ok, Rest2} -> valid_pattern_chars(Rest2);
        error -> false
    end;
valid_pattern_chars(<<_C, Rest/binary>>) ->
    valid_pattern_chars(Rest).

%% After '[': optional '^', one or more items, closing ']'.
%% A ']' first is a literal member. Returns rest after ']'.
scan_class(<<"^", Rest/binary>>) -> scan_class_items(Rest, true);
scan_class(Rest) -> scan_class_items(Rest, false).

scan_class_items(<<"]", Rest/binary>>, First) when First ->
    scan_class_items(Rest, false);
scan_class_items(<<"]", Rest/binary>>, false) ->
    {ok, Rest};
scan_class_items(<<"\\">>, _First) -> error;
scan_class_items(<<"\\", _C, Rest/binary>>, _First) ->
    scan_class_items(Rest, false);
scan_class_items(<<_C, Rest/binary>>, _First) ->
    scan_class_items(Rest, false);
scan_class_items(<<>>, _First) -> error.

glob_match(Pattern, String) ->
    glob(Pattern, String, none).

%% Star = none | {PatternAfterStar, StringAtStar}
glob(<<>>, <<>>, _Star) -> true;
glob(<<"*", Rest/binary>>, String, _Star) ->
    glob(Rest, String, {Rest, String});
glob(Pattern, String, Star) ->
    case match_one(Pattern, String) of
        {ok, Pattern2, String2} -> glob(Pattern2, String2, Star);
        nomatch ->
            case Star of
                {_AfterStar, <<_C, StringRest/binary>>} ->
                    glob(element(1, Star), StringRest,
                         {element(1, Star), StringRest});
                _ -> false
            end
    end.

match_one(<<"?", Pattern/binary>>, <<_C, String/binary>>) ->
    {ok, Pattern, String};
match_one(<<"\\", C, Pattern/binary>>, <<C, String/binary>>) ->
    {ok, Pattern, String};
match_one(<<"[", Pattern/binary>>, <<C, String/binary>>) ->
    case match_class(Pattern, C) of
        {ok, Pattern2} -> {ok, Pattern2, String};
        nomatch -> nomatch
    end;
match_one(<<C, Pattern/binary>>, <<C, String/binary>>) ->
    {ok, Pattern, String};
match_one(_Pattern, _String) ->
    nomatch.

match_class(<<"^", Rest/binary>>, C) ->
    case class_contains(Rest, C) of
        {true, _Rest2} -> nomatch;
        {false, Rest2} -> {ok, Rest2}
    end;
match_class(Rest, C) ->
    case class_contains(Rest, C) of
        {true, Rest2} -> {ok, Rest2};
        {false, _Rest2} -> nomatch
    end.

%% {Found, RestAfterClass}. Caller validated the pattern, so
%% the closing ']' exists. ']' first is a literal member.
class_contains(<<"]", Rest/binary>>, C) ->
    class_items(Rest, C, C =:= $]);
class_contains(Rest, C) ->
    class_items(Rest, C, false).

class_items(<<"]", Rest/binary>>, _C, Found) ->
    {Found, Rest};
class_items(<<Lo, "-", Hi, Rest/binary>>, C, Found)
  when Hi =/= $] ->
    class_items(Rest, C, Found orelse (C >= Lo andalso C =< Hi));
class_items(<<"\\", Ch, Rest/binary>>, C, Found) ->
    class_items(Rest, C, Found orelse C =:= Ch);
class_items(<<Ch, Rest/binary>>, C, Found) ->
    class_items(Rest, C, Found orelse C =:= Ch).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

pubsub_test() ->
    {ok, _} = start_link(),
    Self = self(),
    ?assertEqual(0, publish(<<"news">>, <<"early">>)),
    ?assertEqual({ok, 1}, subscribe(<<"news">>, Self)),
    %% Idempotent re-subscribe: still one subscription, one copy.
    ?assertEqual({ok, 1}, subscribe(<<"news">>, Self)),
    ?assertEqual({ok, 2}, subscribe(<<"sports">>, Self)),
    ?assertEqual(1, publish(<<"news">>, <<"hello">>)),
    receive {beat_pubsub, <<"news">>, <<"hello">>} -> ok
    after 1000 -> error(no_delivery)
    end,
    receive {beat_pubsub, _, _} -> error(duplicate_delivery)
    after 50 -> ok
    end,
    %% Pattern subscription: count includes both kinds, one
    %% copy when exact + pattern match, concrete channel.
    ?assertEqual({ok, 3}, subscribe_pattern(<<"n*">>, Self)),
    ?assertEqual(1, publish(<<"news">>, <<"both">>)),
    receive {beat_pubsub, <<"news">>, <<"both">>} -> ok
    after 1000 -> error(no_pattern_delivery)
    end,
    receive {beat_pubsub, _, _} -> error(duplicate_pattern_delivery)
    after 50 -> ok
    end,
    ?assertEqual([<<"news">>, <<"sports">>], channels(none)),
    ?assertEqual([<<"news">>], channels(<<"n*">>)),
    ?assertEqual([<<"news">>, <<"sports">>], local_channels()),
    %% Remote announcement merges into CHANNELS.
    announce_remote(<<"node-x">>, [<<"remote-chan">>, <<"news">>]),
    timer:sleep(20),
    ?assertEqual([<<"news">>, <<"remote-chan">>, <<"sports">>],
                 channels(none)),
    %% Unsubscribe is a no-op when not held.
    ?assertEqual({ok, 2}, unsubscribe(<<"sports">>, Self)),
    ?assertEqual({ok, 2}, unsubscribe(<<"sports">>, Self)),
    ?assertEqual({ok, 1}, unsubscribe_pattern(<<"n*">>, Self)),
    %% A dead subscriber is removed by its monitor.
    Dead = spawn(fun() -> receive never -> ok end end),
    ?assertEqual({ok, 1}, subscribe(<<"news">>, Dead)),
    exit(Dead, kill),
    timer:sleep(100),
    ?assertEqual(1, publish(<<"news">>, <<"again">>)),
    receive {beat_pubsub, <<"news">>, <<"again">>} -> ok
    after 1000 -> error(no_delivery_after_death)
    end,
    ok = gen_server:stop(?MODULE),
    ?assertEqual(0, publish(<<"news">>, <<"gone">>)).

glob_test() ->
    ?assert(glob_match(<<"p:*">>, <<"p:room1">>)),
    ?assertNot(glob_match(<<"p:*">>, <<"q:room1">>)),
    ?assert(glob_match(<<"h?llo">>, <<"hello">>)),
    ?assertNot(glob_match(<<"h?llo">>, <<"hllo">>)),
    ?assert(glob_match(<<"[abc]x">>, <<"bx">>)),
    ?assert(glob_match(<<"[a-z]x">>, <<"qx">>)),
    ?assertNot(glob_match(<<"[^a-z]x">>, <<"qx">>)),
    ?assert(glob_match(<<"[^a-z]x">>, <<"1x">>)),
    ?assert(glob_match(<<"a\\*b">>, <<"a*b">>)),
    ?assertNot(glob_match(<<"a\\*b">>, <<"axb">>)),
    ?assert(glob_match(<<"*">>, <<>>)),
    ?assert(glob_match(<<"a*b*c">>, <<"aXbYc">>)),
    ?assertNot(glob_match(<<"a*b*c">>, <<"aXcYb">>)),
    ?assert(valid_pattern(<<"p:*">>)),
    ?assertNot(valid_pattern(<<"[">>)),
    ?assertNot(valid_pattern(<<"a\\">>)),
    ?assert(valid_pattern(<<"[]a]">>)).
-endif.
