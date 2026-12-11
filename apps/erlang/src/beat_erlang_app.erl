%% @doc OTP application callback: starts the top supervisor.
-module(beat_erlang_app).
-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    beat_erlang_sup:start_link().

stop(_State) ->
    ok.
