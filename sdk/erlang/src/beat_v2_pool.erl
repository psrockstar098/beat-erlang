%%%-------------------------------------------------------------------
%%% @doc Bounded connection pool for the BEAT v2 Erlang SDK (beat_v2).
%%%
%%% Exclusive checkout: each in-flight operation holds one connection,
%%% driven directly by the borrower process (no gen_server hop per
%%% operation -- the pool is only touched on checkout/checkin).
%%% Lazy dial, broken-client discard, FIFO waiters, borrower-death
%%% reclaim. The pool never retries an operation.
%%%
%%% Options (map or proplist): all beat_v2:connect/1 options plus
%%%   size           :: pos_integer() (default 16)
%%%   prewarm        :: boolean() (default false)
%%%   ping_on_acquire:: boolean() (default false; one PING round trip
%%%                     per checkout validates idle clients)
%%% @end
%%%-------------------------------------------------------------------
-module(beat_v2_pool).
-behaviour(gen_server).

-export([start_link/1, start/1, stop/1, checkout/1, checkout/2,
         try_checkout/1, checkin/2, checkin/3, with_client/2, with_client/3,
         stats/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-record(state, {opts, size, idle = [],        %% [{Client, DetachedState}]
                out = #{},                    %% Ref -> {Pid, MonRef}
                waiters = queue:new(),        %% {From, Pid, MonRef}
                total = 0}).

start_link(Opts) -> gen_server:start_link(?MODULE, Opts, []).
start(Opts) -> gen_server:start(?MODULE, Opts, []).
stop(Pool) -> gen_server:stop(Pool).

%% checkout(Pool) blocks until a client is free (or dial succeeds).
%% checkout(Pool, TimeoutMs | try): `nowait' returns
%% {error, pool_exhausted} instead of blocking (Go TryAcquire twin);
%% a timeout returns {error, timeout}.
checkout(Pool) -> checkout(Pool, infinity).

checkout(Pool, nowait) -> try_checkout(Pool);
checkout(Pool, Timeout) ->
    %% Waiter timeout is enforced server-side so it returns
    %% {error, timeout} instead of a gen_server:call exit.
    CallTimeout = case Timeout of infinity -> infinity; T -> T + 5000 end,
    case gen_server:call(Pool, {checkout, self(), Timeout}, CallTimeout) of
        {ok, Client, Detached} ->
            beat_v2:attach(Client, Detached),
            {ok, Client};
        {error, _} = Err -> Err
    end.

try_checkout(Pool) ->
    case gen_server:call(Pool, {try_checkout, self()}) of
        {ok, Client, Detached} ->
            beat_v2:attach(Client, Detached),
            {ok, Client};
        {error, _} = Err -> Err
    end.

%% Return a client. Broken clients (closed handle, or checkin/3 with
%% `broken') are discarded and replaced lazily on next checkout.
checkin(Pool, Client) -> checkin(Pool, Client, ok).

checkin(Pool, Client, Health) ->
    {C, Detached} = beat_v2:detach(Client),
    Broken = Health =:= broken orelse
        case Detached of
            {beat_v2_detached, St, _, _} -> St =:= closed orelse St =:= undefined;
            _ -> true
        end,
    case Broken of
        true -> discard(C, Detached);
        false -> ok = beat_v2:controlling_process(C, pool_pid(Pool))
    end,
    gen_server:cast(Pool, {checkin, self(), C, Detached, Broken}),
    ok.

pool_pid(Pid) when is_pid(Pid) -> Pid;
pool_pid(Name) when is_atom(Name) -> whereis(Name).

%% Borrow, run Fun(Client), always return/discard the client.
%% If Fun returns {error, {io,_}|timeout|{protocol,_}} or raises,
%% the client is discarded; the error/exception propagates.
with_client(Pool, Fun) -> with_client(Pool, infinity, Fun).

with_client(Pool, Timeout, Fun) ->
    case checkout(Pool, Timeout) of
        {ok, Client} ->
            try Fun(Client) of
                Result ->
                    case beat_v2:is_closed(Client) of
                        true -> checkin(Pool, Client, broken);
                        false -> checkin(Pool, Client)
                    end,
                    Result
            catch
                Class:Reason:Stack ->
                    checkin(Pool, Client, broken),
                    erlang:raise(Class, Reason, Stack)
            end;
        {error, _} = Err -> Err
    end.

stats(Pool) -> gen_server:call(Pool, stats).

%%% gen_server callbacks

init(Opts0) ->
    Opts = case Opts0 of
               M when is_map(M) -> M;
               L when is_list(L) -> maps:from_list(L)
           end,
    Size = maps:get(size, Opts, 16),
    State = #state{opts = Opts, size = Size},
    case maps:get(prewarm, Opts, false) of
        false -> {ok, State};
        true ->
            {Idle, Total} = prewarm(Opts, Size, [], 0),
            {ok, State#state{idle = Idle, total = Total}}
    end.

prewarm(_Opts, 0, Idle, Total) -> {Idle, Total};
prewarm(Opts, N, Idle, Total) ->
    case beat_v2:connect(Opts) of
        {ok, C} ->
            {C1, Detached} = beat_v2:detach(C),
            prewarm(Opts, N - 1, [{C1, Detached} | Idle], Total + 1);
        {error, _} -> {Idle, Total}
    end.

handle_call({checkout, Pid, Timeout}, From, State) ->
    case take_idle_or_dial(Pid, State) of
        {ok, Client, Detached, State1} ->
            {reply, {ok, Client, Detached}, State1};
        {error, _} = Err ->
            {reply, Err, State};
        full ->
            Mon = erlang:monitor(process, Pid),
            case Timeout of
                infinity -> ok;
                T -> erlang:send_after(T, self(), {waiter_timeout, From})
            end,
            Waiters = queue:in({From, Pid, Mon}, State#state.waiters),
            {noreply, State#state{waiters = Waiters}}
    end;
handle_call({try_checkout, Pid}, _From, State) ->
    case take_idle_or_dial(Pid, State) of
        {ok, Client, Detached, State1} ->
            {reply, {ok, Client, Detached}, State1};
        {error, _} = Err -> {reply, Err, State};
        full -> {reply, {error, pool_exhausted}, State}
    end;
handle_call(stats, _From, State) ->
    {reply, #{size => State#state.size, total => State#state.total,
              idle => length(State#state.idle),
              out => maps:size(State#state.out),
              waiters => queue:len(State#state.waiters)}, State};
handle_call(_Other, _From, State) ->
    {reply, {error, unknown_call}, State}.

handle_cast({checkin, Pid, Client, Detached, Broken}, State) ->
    State1 = release_out(Pid, Client, State),
    case Broken of
        true ->
            {noreply, serve_waiters(State1#state{total = State1#state.total - 1})};
        false ->
            case queue:out(State1#state.waiters) of
                {{value, {From, WPid, WMon}}, Waiters1} ->
                    case hand_over(Client, Detached, WPid) of
                        ok ->
                            gen_server:reply(From, {ok, Client, Detached}),
                            Out = maps:put(client_ref(Client), {WPid, WMon},
                                           State1#state.out),
                            {noreply, State1#state{waiters = Waiters1, out = Out}};
                        {error, _} ->
                            discard(Client, Detached),
                            gen_server:reply(From, {error, {io, closed}}),
                            erlang:demonitor(WMon, [flush]),
                            {noreply, serve_waiters(
                                        State1#state{waiters = Waiters1,
                                                     total = State1#state.total - 1})}
                    end;
                {empty, _} ->
                    {noreply, State1#state{idle = [{Client, Detached} |
                                                    State1#state.idle]}}
            end
    end;
handle_cast(_Other, State) -> {noreply, State}.

handle_info({waiter_timeout, From}, State) ->
    Waiters = queue:filter(
                fun({F, _Pid, Mon}) ->
                        case F =:= From of
                            true ->
                                gen_server:reply(From, {error, timeout}),
                                erlang:demonitor(Mon, [flush]),
                                false;
                            false -> true
                        end
                end, State#state.waiters),
    {noreply, State#state{waiters = Waiters}};
handle_info({'DOWN', Mon, process, Pid, _Reason}, State) ->
    %% Borrower died holding a client: its socket died with it
    %% (controlling process), so just free the slot. Waiter died:
    %% drop it from the queue.
    Out = maps:filter(fun(_Ref, {P, M}) -> not (P =:= Pid andalso M =:= Mon) end,
                      State#state.out),
    Freed = maps:size(State#state.out) - maps:size(Out),
    Waiters = queue:filter(fun({_F, P, M}) -> not (P =:= Pid andalso M =:= Mon) end,
                           State#state.waiters),
    State1 = State#state{out = Out, waiters = Waiters,
                         total = State#state.total - Freed},
    {noreply, serve_waiters(State1)};
handle_info(_Other, State) -> {noreply, State}.

terminate(_Reason, State) ->
    [discard(C, D) || {C, D} <- State#state.idle],
    ok.

%%% internals

client_ref({beat_v2_client, Ref, _, _, _}) -> Ref.

take_idle_or_dial(Pid, State) ->
    case State#state.idle of
        [{Client, Detached} | Rest] ->
            %% Pool owns idle sockets: ping (if enabled) while still
            %% owner, then hand over. controlling_process/2 must be
            %% called by the current owner.
            case maybe_ping(State, Client, Detached) of
                {ok, Detached1} ->
                    case hand_over(Client, Detached1, Pid) of
                        ok ->
                            Mon = erlang:monitor(process, Pid),
                            Out = maps:put(client_ref(Client), {Pid, Mon},
                                           State#state.out),
                            {ok, Client, Detached1,
                             State#state{idle = Rest, out = Out}};
                        {error, _} ->
                            discard(Client, Detached1),
                            take_idle_or_dial(Pid, State#state{
                                                     idle = Rest,
                                                     total = State#state.total - 1})
                    end;
                broken ->
                    %% Dead idle client: discard, try again.
                    take_idle_or_dial(Pid, State#state{
                                             idle = Rest,
                                             total = State#state.total - 1})
            end;
        [] when State#state.total < State#state.size ->
            case beat_v2:connect(State#state.opts) of
                {ok, Client} ->
                    {C1, Detached} = beat_v2:detach(Client),
                    case hand_over(C1, Detached, Pid) of
                        ok ->
                            Mon = erlang:monitor(process, Pid),
                            Out = maps:put(client_ref(C1), {Pid, Mon},
                                           State#state.out),
                            {ok, C1, Detached,
                             State#state{total = State#state.total + 1, out = Out}};
                        {error, Reason} ->
                            discard(C1, Detached),
                            {error, {io, Reason}}
                    end;
                {error, _} = Err -> Err
            end;
        [] -> full
    end.

hand_over(Client, _Detached, Pid) ->
    beat_v2:controlling_process(Client, Pid).

%% ping_on_acquire runs in the pool process while it still owns the
%% idle socket; state is attached here and re-detached for borrower.
maybe_ping(State, Client, Detached) ->
    case maps:get(ping_on_acquire, State#state.opts, false) of
        false -> {ok, Detached};
        true ->
            beat_v2:attach(Client, Detached),
            Result = beat_v2:ping(Client),
            {_C, NewDetached} = beat_v2:detach(Client),
            case Result of
                ok -> {ok, NewDetached};
                {error, _} ->
                    discard(Client, Detached),
                    broken
            end
    end.

release_out(Pid, Client, State) ->
    Ref = client_ref(Client),
    case maps:take(Ref, State#state.out) of
        {{Pid, Mon}, Out1} ->
            erlang:demonitor(Mon, [flush]),
            State#state{out = Out1};
        _ -> State
    end.

%% After a slot frees (broken discard / borrower death), dial for
%% the head waiter if capacity allows.
serve_waiters(State) ->
    case queue:out(State#state.waiters) of
        {empty, _} -> State;
        {{value, {From, Pid, Mon}}, Waiters1} ->
            case State#state.total < State#state.size of
                false -> State;
                true ->
                    case beat_v2:connect(State#state.opts) of
                        {ok, Client} ->
                            {C1, Detached} = beat_v2:detach(Client),
                            case hand_over(C1, Detached, Pid) of
                                ok ->
                                    gen_server:reply(From, {ok, C1, Detached}),
                                    Out = maps:put(client_ref(C1), {Pid, Mon},
                                                   State#state.out),
                                    serve_waiters(State#state{
                                                    waiters = Waiters1, out = Out,
                                                    total = State#state.total + 1});
                                {error, Reason} ->
                                    discard(C1, Detached),
                                    gen_server:reply(From, {error, {io, Reason}}),
                                    erlang:demonitor(Mon, [flush]),
                                    serve_waiters(State#state{waiters = Waiters1})
                            end;
                        {error, _} = Err ->
                            gen_server:reply(From, Err),
                            erlang:demonitor(Mon, [flush]),
                            serve_waiters(State#state{waiters = Waiters1})
                    end
            end
    end.

%% Close a client being discarded. If its state is already `closed'
%% the socket was closed by the failing operation; otherwise close
%% it for real (beat_v2:close/1 no-ops on a `closed' state).
discard(Client, {beat_v2_detached, closed, _, _} = D) ->
    beat_v2:attach(Client, D), ok;
discard(Client, Detached) ->
    beat_v2:attach(Client, Detached),
    beat_v2:close(Client).
