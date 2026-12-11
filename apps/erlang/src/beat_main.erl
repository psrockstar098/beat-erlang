%% @doc CLI entry point. Invoked by run.sh as:
%%   erl -noshell -pa ebin \
%%       -eval 'beat_main:main(init:get_plain_arguments()).' \
%%       -extra <args...>
%%
%% Usage:
%%   run.sh --port <n> --data-dir <path>
%%          [--peers host:port,host:port] [--gossip] [--node <name>]
%%          [--dist-peer <node@host> ...] [--tls] [--help]
%%
%% Defaults: port 5555, data-dir ./data, no peers, no node, no TLS.
%% --peers are TCP ports; the gossip UDP port is tcp_port + 1000.
%% The gossip listener binds only when --peers or --gossip is
%% given; --gossip also allows join-based formation from unknown
%% peers (trusted network only, see docs/security-erlang.md).
-module(beat_main).
-export([main/1]).

main(Args) ->
    case parse_args(Args, #{port => 5555, data_dir => "./data",
                            peers => [], gossip => false, node => undefined,
                            tls => false, dist_peers => []}) of
        {help} ->
            usage(),
            halt(0);
        {ok, Opts} ->
            run(Opts);
        {error, Reason} ->
            io:format("error: ~s~n", [Reason]),
            usage(),
            halt(1)
    end.

run(Opts) ->
    DataDir = maps:get(data_dir, Opts),
    ok = filelib:ensure_dir(filename:join(DataDir, "x")),
    case maps:get(node, Opts) of
        undefined -> ok;
        NodeName ->
            case beat_dist:start(NodeName, maps:get(dist_peers, Opts)) of
                ok -> ok;
                {error, Reason} ->
                    io:format("error: distributed start failed: ~p~n", [Reason]),
                    halt(1)
            end
    end,
    %% NOTE: application:load/1 applies the .app file's env list,
    %% so env MUST be set after load (set_env before load is
    %% overwritten by the .app defaults).
    ok = application:load(beat_erlang),
    ok = application:set_env(beat_erlang, port, maps:get(port, Opts)),
    ok = application:set_env(beat_erlang, data_dir, DataDir),
    ok = application:set_env(beat_erlang, peers, maps:get(peers, Opts)),
    ok = application:set_env(beat_erlang, gossip, maps:get(gossip, Opts)),
    ok = application:set_env(beat_erlang, tls, maps:get(tls, Opts)),
    case application:ensure_all_started(beat_erlang) of
        {ok, _} ->
            %% Block forever; -noshell -eval exits when main returns.
            receive after infinity -> ok end;
        {error, StartReason} ->
            io:format("error: failed to start beat_erlang: ~p~n", [StartReason]),
            halt(1)
    end.

usage() ->
    io:format("usage: run.sh [--port <n>] [--data-dir <path>]~n"
              "               [--peers host:port,host:port] [--gossip]~n"
              "               [--node <name>] [--dist-peer <node@host> ...]~n"
              "               [--tls] [--help]~n"
              "  defaults: port 5555, data-dir ./data, no peers, no TLS~n"
              "  gossip UDP port is tcp_port + 1000~n").

%% ------------------------------------------------------------------
%% Arg parsing
%% ------------------------------------------------------------------

parse_args([], Opts) -> {ok, Opts};
parse_args(["--help" | _], _Opts) -> {help};
parse_args(["--port", PortStr | Rest], Opts) ->
    case string:to_integer(PortStr) of
        {Port, []} when Port >= 1, Port =< 65535 ->
            parse_args(Rest, Opts#{port => Port});
        _ ->
            {error, "invalid --port value: " ++ PortStr}
    end;
parse_args(["--data-dir", Dir | Rest], Opts) ->
    parse_args(Rest, Opts#{data_dir => Dir});
parse_args(["--peers", PeersStr | Rest], Opts) ->
    case parse_peers(PeersStr) of
        {ok, Peers} -> parse_args(Rest, Opts#{peers => Peers});
        {error, Reason} -> {error, Reason}
    end;
parse_args(["--gossip" | Rest], Opts) ->
    parse_args(Rest, Opts#{gossip => true});
parse_args(["--node", Node | Rest], Opts) ->
    parse_args(Rest, Opts#{node => Node});
parse_args(["--dist-peer", Peer | Rest], Opts) ->
    DistPeers = maps:get(dist_peers, Opts),
    parse_args(Rest, Opts#{dist_peers => DistPeers ++ [list_to_atom(Peer)]});
parse_args(["--tls" | Rest], Opts) ->
    parse_args(Rest, Opts#{tls => true});
parse_args([Unknown | _], _Opts) ->
    {error, "unknown argument: " ++ Unknown}.

parse_peers("") -> {ok, []};
parse_peers(Str) ->
    Parts = string:split(Str, ",", all),
    Parsed = [parse_peer(P) || P <- Parts],
    case lists:filter(fun({error, _}) -> true; (_) -> false end, Parsed) of
        [] -> {ok, [P || {ok, P} <- Parsed]};
        [{error, Reason} | _] -> {error, Reason}
    end.

parse_peer(Str) ->
    case string:split(Str, ":") of
        [Host, PortStr] ->
            case string:to_integer(PortStr) of
                {Port, []} when Port >= 1, Port =< 65535 ->
                    {ok, {Host, Port}};
                _ ->
                    {error, "invalid peer port in: " ++ Str}
            end;
        _ ->
            {error, "invalid peer (want host:port): " ++ Str}
    end.
