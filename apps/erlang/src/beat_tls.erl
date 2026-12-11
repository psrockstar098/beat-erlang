%% @doc mTLS listener options.
%%
%% Certificates are generated at RUNTIME by run.sh (openssl) into
%% <data-dir>/tls/ and are never committed: ca.crt / server.crt /
%% server.key / client.crt / client.key. This module only assembles
%% the ssl options the acceptor passes to ssl:listen/2.
%%
%% Server requirements: a client certificate signed by the same CA,
%% verified as a peer (verify_peer + fail_if_no_peer_cert). The
%% client side of a test uses <data-dir>/tls/client.crt +
%% client.key with openssl s_client, or ssl:connect/3 with the same
%% files.
-module(beat_tls).
-export([ssl_options/1, cert_paths/1]).

cert_paths(DataDir) ->
    TlsDir = filename:join(DataDir, "tls"),
    #{cacert => filename:join(TlsDir, "ca.crt"),
      cert => filename:join(TlsDir, "server.crt"),
      key => filename:join(TlsDir, "server.key"),
      client_cert => filename:join(TlsDir, "client.crt"),
      client_key => filename:join(TlsDir, "client.key")}.

ssl_options(DataDir) ->
    #{cacert := Ca, cert := Cert, key := Key} = cert_paths(DataDir),
    [{certfile, Cert},
     {keyfile, Key},
     {cacertfile, Ca},
     {verify, verify_peer},
     {fail_if_no_peer_cert, true},
     {versions, ['tlsv1.2', 'tlsv1.3']},
     {reuse_sessions, false}].
