%% @doc Local-node publish/subscribe registry (PUBLISH/SUBSCRIBE).
%%
%% One gen_server holding Channel -> #{Pid => MonitorRef}.
%% Subscribers are connection actors; a monitor per subscriber
%% pid (not per channel) removes every subscription when the
%% connection dies for any reason (QUIT, CRASH, socket error),
%% so there is no UNSUBSCRIBE command and no leak path.
%%
%% Delivery is fire-and-forget into each subscriber's mailbox as
%% {beat_pubsub, Channel, Msg}: at-most-once, no persistence, no
%% cross-node replication (a PUBLISH reaches subscribers on this
%% node only -- see docs/protocol.md). publish/2 returns how many
%% local subscribers the message was queued to, including the
%% publisher itself if it is subscribed. A subscriber that does
%% not read lets its mailbox grow; the connection actor sends to
%% its socket synchronously, so a stalled client backs up only
%% its own mailbox, never the publisher or other subscribers.
-module(beat_pubsub).
-behaviour(gen_server).

-export([start_link/0, subscribe/2, publish/2]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-record(state, {channels = #{} :: #{binary() => #{pid() => true}},
                monitors = #{} :: #{pid() => reference()}}).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

%% Idempotent: subscribing twice to one channel is one
%% subscription. Returns this pid's total subscription count.
subscribe(Channel, Pid) ->
    gen_server:call(?MODULE, {subscribe, Channel, Pid}, infinity).

%% Queue Msg to every current local subscriber of Channel.
%% Returns the number queued to (0 when nobody listens, or when
%% the registry is not running, e.g. bare beat_kv unit tests).
publish(Channel, Msg) ->
    case whereis(?MODULE) of
        undefined -> 0;
        _Pid ->
            try gen_server:call(?MODULE, {publish, Channel, Msg}, infinity)
            catch exit:_ -> 0
            end
    end.

init([]) ->
    {ok, #state{}}.

handle_call({subscribe, Channel, Pid}, _From, S) ->
    S1 = ensure_monitor(Pid, S),
    Subs = maps:get(Channel, S1#state.channels, #{}),
    Channels = maps:put(Channel, maps:put(Pid, true, Subs),
                        S1#state.channels),
    Count = maps:fold(fun(_Ch, M, Acc) ->
                              case maps:is_key(Pid, M) of
                                  true -> Acc + 1;
                                  false -> Acc
                              end
                      end, 0, Channels),
    {reply, {ok, Count}, S1#state{channels = Channels}};
handle_call({publish, Channel, Msg}, _From, S) ->
    Subs = maps:get(Channel, S#state.channels, #{}),
    maps:foreach(fun(Pid, true) -> Pid ! {beat_pubsub, Channel, Msg} end,
                 Subs),
    {reply, map_size(Subs), S};
handle_call(_Req, _From, S) ->
    {reply, ok, S}.

handle_cast(_Msg, S) -> {noreply, S}.

handle_info({'DOWN', _Ref, process, Pid, _Reason}, S) ->
    Channels = maps:fold(
                 fun(Ch, Subs, Acc) ->
                         case maps:remove(Pid, Subs) of
                             Empty when map_size(Empty) =:= 0 -> Acc;
                             Rest -> maps:put(Ch, Rest, Acc)
                         end
                 end, #{}, S#state.channels),
    {noreply, S#state{channels = Channels,
                      monitors = maps:remove(Pid, S#state.monitors)}};
handle_info(_Info, S) -> {noreply, S}.

terminate(_Reason, _S) -> ok.

ensure_monitor(Pid, S) ->
    case maps:is_key(Pid, S#state.monitors) of
        true -> S;
        false ->
            Ref = erlang:monitor(process, Pid),
            S#state{monitors = maps:put(Pid, Ref, S#state.monitors)}
    end.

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
-endif.
