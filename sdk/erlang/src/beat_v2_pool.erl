%%%-------------------------------------------------------------------
%%% @doc Bounded connection pool for the BEAT v2 Erlang SDK (beat_v2).
%%%
%%% Exclusive checkout: each in-flight operation holds one connection,
%%% driven directly by the borrower process (no gen_server hop per
%%% operation -- the pool is only touched on checkout/checkin).
%%% Lazy dial, broken-client discard, FIFO waiters, borrower-death
%%% reclaim. The pool never retries an operation.
%%%
%%% Direct ops (get/set/incr/del/publish) take an ETS fast lane when
%%% an idle client is available and the pool is plain-TCP without
%%% ping_on_acquire: borrow/checkin are atomic ETS take/insert in
%%% the caller, no gen_server hop, no monitor, no socket ownership
%%% transfer (passive sockets are driven by the borrower; the pool
%%% keeps ownership). Under contention they queue in the pool
%%% process via a plain message, same FIFO as checkout waiters.
%%% Trade-off: a borrower killed mid-op leaks that slot until pool
%%% restart -- with_client/checkout keep the monitored, reclaiming
%%% path. TLS / ping_on_acquire pools route direct ops through
%%% with_client.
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
         stats/1, get/2, set/3, incr/2, del/2, publish/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-record(state, {opts, size, idle = [],        %% [{Client, DetachedState}]
                out = #{},                    %% Ref -> {Pid, MonRef}
                waiters = queue:new(),        %% {call,From,Pid,Mon}|{direct,Pid,Ref}
                total = 0,
                fast = undefined}).           %% {EtsTid, WaiterAtomics}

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

%% Direct ops on the ETS fast lane (see module doc); fall back to
%% the monitored with_client path when no idle client is free.
get(Pool, Key) -> direct(Pool, fun(C) -> beat_v2:get(C, Key) end).
set(Pool, Key, Val) -> direct(Pool, fun(C) -> beat_v2:set(C, Key, Val) end).
incr(Pool, Key) -> direct(Pool, fun(C) -> beat_v2:incr(C, Key) end).
del(Pool, Key) -> direct(Pool, fun(C) -> beat_v2:del(C, Key) end).
publish(Pool, Ch, Msg) ->
    direct(Pool, fun(C) -> beat_v2:publish(C, Ch, Msg) end).

direct(Pool, Fun) ->
    case fast_borrow(Pool) of
        {ok, Client, Fast} ->
            try Fun(Client) of
                Result ->
                    fast_return(Pool, Client, Fast,
                                beat_v2:is_closed(Client)),
                    Result
            catch
                Class:Reason:Stack ->
                    fast_return(Pool, Client, Fast, true),
                    erlang:raise(Class, Reason, Stack)
            end;
        {error, _} = Err -> Err;
        none ->
            with_client(Pool, Fun)
    end.

%% ETS take when idle; otherwise queue in the pool process via a
%% plain message (no gen_server:call, monitor, or socket ownership
%% transfer -- the contended shape). `none' only when the pool has
%% no fast lane (TLS / ping_on_acquire): monitored path then.
fast_borrow(Pool) ->
    Pid = pool_pid(Pool),
    case persistent_term:get({?MODULE, Pid}, undefined) of
        undefined -> none;
        {Tid, Waiters} = Fast ->
            %% Queued waiters have priority (FIFO fairness).
            case atomics:get(Waiters, 1) of
                0 ->
                    case fast_take(Tid, Fast, 4) of
                        {ok, _, _} = Ok -> Ok;
                        none -> direct_wait(Pid, Fast)
                    end;
                _ -> direct_wait(Pid, Fast)
            end
    end.

direct_wait(Pid, Fast) ->
    Ref = make_ref(),
    %% Pool monitor cached in the pdict: monitor/demonitor per
    %% contended op measurably costs; one monitor per borrower
    %% process per pool is enough to fail fast on pool death.
    Mon = case get({beat_v2_pool_mon, Pid}) of
              undefined ->
                  M = erlang:monitor(process, Pid),
                  put({beat_v2_pool_mon, Pid}, M),
                  M;
              M -> M
          end,
    Pid ! {direct_take, self(), Ref},
    receive
        {Ref, {ok, Client, Detached}} ->
            beat_v2:attach(Client, Detached),
            {ok, Client, Fast};
        {Ref, {error, _} = Err} ->
            Err;
        {'DOWN', Mon, process, Pid, _} ->
            erase({beat_v2_pool_mon, Pid}),
            {error, {io, closed}}
    end.

fast_take(_Tid, _Fast, 0) -> none;
fast_take(Tid, Fast, Tries) ->
    case ets:first(Tid) of
        '$end_of_table' -> none;
        Ref ->
            case ets:take(Tid, Ref) of
                [{Ref, Client, Detached}] ->
                    beat_v2:attach(Client, Detached),
                    {ok, Client, Fast};
                [] -> fast_take(Tid, Fast, Tries - 1)
            end
    end.

fast_return(Pool, Client, {Tid, Waiters}, Broken) ->
    {C, Detached} = beat_v2:detach(Client),
    case Broken of
        true ->
            discard(C, Detached),
            gen_server:cast(Pool, {fast_discard, C});
        false ->
            ets:insert(Tid, {client_ref(C), C, Detached}),
            %% A waiter may have queued while we ran: hand the
            %% client to the pool process for FIFO handoff instead
            %% of leaving it in ETS. If another borrower already
            %% took it, that borrower's return re-checks waiters.
            case atomics:get(Waiters, 1) of
                0 -> ok;
                _ ->
                    case ets:take(Tid, client_ref(C)) of
                        [{_, C, Detached}] ->
                            gen_server:cast(Pool,
                                            {checkin, self(), C,
                                             Detached, false});
                        [] -> ok
                    end
            end
    end,
    ok.

%%% gen_server callbacks

init(Opts0) ->
    Opts = case Opts0 of
               M when is_map(M) -> M;
               L when is_list(L) -> maps:from_list(L)
           end,
    Size = maps:get(size, Opts, 16),
    %% ETS fast lane only for plain TCP without ping_on_acquire:
    %% ssl sockets and ping validation need the owner process.
    Fast = case maps:get(tls, Opts, false) =:= false andalso
                maps:get(ping_on_acquire, Opts, false) =:= false of
               true ->
                   F = {ets:new(beat_v2_pool_idle,
                                [set, public,
                                 {read_concurrency, true},
                                 {write_concurrency, true}]),
                        atomics:new(1, [])},
                   persistent_term:put({?MODULE, self()}, F),
                   F;
               false -> undefined
           end,
    State = #state{opts = Opts, size = Size, fast = Fast},
    case maps:get(prewarm, Opts, false) of
        false -> {ok, State};
        true ->
            {Idle, Total} = prewarm(Opts, Size, [], 0),
            case Fast of
                undefined -> {ok, State#state{idle = Idle, total = Total}};
                {FastTid, _} ->
                    [ets:insert(FastTid, {client_ref(C), C, D})
                     || {C, D} <- Idle],
                    {ok, State#state{total = Total}}
            end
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
            Waiters = queue:in({call, From, Pid, Mon}, State#state.waiters),
            State1 = State#state{waiters = Waiters},
            sync_waiters(State1),
            {noreply, State1}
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
            State2 = serve_waiters(State1#state{total = State1#state.total - 1}),
            sync_waiters(State2),
            {noreply, State2};
        false ->
            case queue:out(State1#state.waiters) of
                {{value, Waiter}, Waiters1} ->
                    State2 = hand_to_waiter(Waiter, Client, Detached,
                                            State1#state{waiters = Waiters1}),
                    sync_waiters(State2),
                    {noreply, State2};
                {empty, _} ->
                    case State1#state.fast of
                        undefined ->
                            {noreply, State1#state{idle = [{Client, Detached} |
                                                            State1#state.idle]}};
                        {Tid, _} ->
                            ets:insert(Tid, {client_ref(Client), Client,
                                             Detached}),
                            {noreply, State1}
                    end
            end
    end;
handle_cast({fast_discard, _Client}, State) ->
    State1 = serve_waiters(State#state{total = State#state.total - 1}),
    sync_waiters(State1),
    {noreply, State1};
handle_cast(_Other, State) -> {noreply, State}.

handle_info({direct_take, Pid, Ref}, State) ->
    case take_idle_or_dial_direct(State) of
        {ok, Client, Detached, State1} ->
            Pid ! {Ref, {ok, Client, Detached}},
            {noreply, State1};
        {error, _} = Err ->
            Pid ! {Ref, Err},
            {noreply, State};
        full ->
            Waiters = queue:in({direct, Pid, Ref}, State#state.waiters),
            State1 = State#state{waiters = Waiters},
            sync_waiters(State1),
            {noreply, State1}
    end;
handle_info({waiter_timeout, From}, State) ->
    Waiters = queue:filter(
                fun({call, F, _Pid, Mon}) ->
                        case F =:= From of
                            true ->
                                gen_server:reply(From, {error, timeout}),
                                erlang:demonitor(Mon, [flush]),
                                false;
                            false -> true
                        end;
                   (_) -> true
                end, State#state.waiters),
    State1 = State#state{waiters = Waiters},
    sync_waiters(State1),
    {noreply, State1};
handle_info({'DOWN', Mon, process, Pid, _Reason}, State) ->
    %% Borrower died holding a client: its socket died with it
    %% (controlling process), so just free the slot. Waiter died:
    %% drop it from the queue.
    Out = maps:filter(fun(_Ref, {P, M}) -> not (P =:= Pid andalso M =:= Mon) end,
                      State#state.out),
    Freed = maps:size(State#state.out) - maps:size(Out),
    Waiters = queue:filter(
                fun({call, _F, P, M}) -> not (P =:= Pid andalso M =:= Mon);
                   (_) -> true
                end, State#state.waiters),
    State1 = State#state{out = Out, waiters = Waiters,
                         total = State#state.total - Freed},
    State2 = serve_waiters(State1),
    sync_waiters(State2),
    {noreply, State2};
handle_info(_Other, State) -> {noreply, State}.

terminate(_Reason, State) ->
    [discard(C, D) || {C, D} <- State#state.idle],
    case State#state.fast of
        undefined -> ok;
        {Tid, _} ->
            persistent_term:erase({?MODULE, self()}),
            [discard(C, D) || {_Ref, C, D} <- ets:tab2list(Tid)],
            ets:delete(Tid)
    end,
    ok.

%%% internals

client_ref({beat_v2_client, Ref, _, _, _}) -> Ref.

sync_waiters(#state{fast = undefined}) -> ok;
sync_waiters(#state{fast = {_, Waiters}, waiters = Q}) ->
    atomics:put(Waiters, 1, queue:len(Q)),
    ok.

take_idle_or_dial(Pid, State) ->
    %% Idle clients may sit in the ETS fast lane; pull one into
    %% the slow path before considering a dial.
    State0 = case {State#state.idle, State#state.fast} of
                 {[], {Tid, _}} ->
                     case ets:first(Tid) of
                         '$end_of_table' -> State;
                         Ref ->
                             case ets:take(Tid, Ref) of
                                 [{Ref, C, D}] ->
                                     State#state{idle = [{C, D}]};
                                 [] -> State
                             end
                     end;
                 _ -> State
             end,
    take_idle_or_dial1(Pid, State0).

take_idle_or_dial1(Pid, State) ->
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
%% Hand a returned client to the head waiter. Call waiters get
%% socket ownership + borrower monitor (reclaim path); direct
%% waiters get a plain message, pool keeps socket ownership.
hand_to_waiter({call, From, WPid, WMon}, Client, Detached, State) ->
    case hand_over(Client, Detached, WPid) of
        ok ->
            gen_server:reply(From, {ok, Client, Detached}),
            Out = maps:put(client_ref(Client), {WPid, WMon},
                           State#state.out),
            State#state{out = Out};
        {error, _} ->
            discard(Client, Detached),
            gen_server:reply(From, {error, {io, closed}}),
            erlang:demonitor(WMon, [flush]),
            serve_waiters(State#state{total = State#state.total - 1})
    end;
hand_to_waiter({direct, WPid, Ref}, Client, Detached, State) ->
    WPid ! {Ref, {ok, Client, Detached}},
    State.

%% Direct-lane borrow from the pool process: idle (ETS or state)
%% or dial, no ownership transfer, no borrower monitor.
take_idle_or_dial_direct(State) ->
    case State#state.fast of
        {Tid, _} ->
            case ets:first(Tid) of
                '$end_of_table' -> take_idle_or_dial_direct1(State);
                Ref ->
                    case ets:take(Tid, Ref) of
                        [{Ref, C, D}] -> {ok, C, D, State};
                        [] -> take_idle_or_dial_direct1(State)
                    end
            end;
        undefined -> take_idle_or_dial_direct1(State)
    end.

take_idle_or_dial_direct1(State) ->
    case State#state.idle of
        [{Client, Detached} | Rest] ->
            {ok, Client, Detached, State#state{idle = Rest}};
        [] when State#state.total < State#state.size ->
            case beat_v2:connect(State#state.opts) of
                {ok, Client} ->
                    {C1, Detached} = beat_v2:detach(Client),
                    {ok, C1, Detached,
                     State#state{total = State#state.total + 1}};
                {error, _} = Err -> Err
            end;
        [] -> full
    end.

serve_waiters(State) ->
    case queue:out(State#state.waiters) of
        {empty, _} -> State;
        {{value, Waiter}, Waiters1} ->
            case State#state.total < State#state.size of
                false -> State;
                true ->
                    case beat_v2:connect(State#state.opts) of
                        {ok, Client} ->
                            {C1, Detached} = beat_v2:detach(Client),
                            State1 = hand_to_waiter(
                                       Waiter, C1, Detached,
                                       State#state{waiters = Waiters1,
                                                   total = State#state.total + 1}),
                            serve_waiters(State1);
                        {error, _} = Err ->
                            waiter_error(Waiter, Err),
                            serve_waiters(State#state{waiters = Waiters1})
                    end
            end
    end.

waiter_error({call, From, _Pid, Mon}, Err) ->
    gen_server:reply(From, Err),
    erlang:demonitor(Mon, [flush]);
waiter_error({direct, Pid, Ref}, Err) ->
    Pid ! {Ref, Err}.

%% Close a client being discarded. If its state is already `closed'
%% the socket was closed by the failing operation; otherwise close
%% it for real (beat_v2:close/1 no-ops on a `closed' state).
discard(Client, {beat_v2_detached, closed, _, _} = D) ->
    beat_v2:attach(Client, D), ok;
discard(Client, Detached) ->
    beat_v2:attach(Client, Detached),
    beat_v2:close(Client).
