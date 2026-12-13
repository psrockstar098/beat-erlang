using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace Beat
{
    /// <summary>
    /// Zero-dependency Beat client. One connection per client; a client
    /// is <b>not</b> thread-safe — concurrency goes through
    /// <see cref="BeatPool"/> (exclusive checkout), like the Go/JS SDKs.
    ///
    /// No hidden retries: a failed write may or may not have applied.
    /// <see cref="ReconnectAsync"/> redials only, never replays an
    /// operation; whether to re-issue is the caller's decision.
    ///
    /// Performance shape (goal: beat competent raw Socket code):
    /// blocking fast-path transport by default (see
    /// <see cref="BeatOptions.AsyncIo"/>), prepared-line cache for
    /// repeated commands, reused read/write buffers, in-place reply
    /// parsing, reusable <see cref="BeatBatch"/> pipelines with
    /// caller-owned results. Single ops allocate only the returned
    /// string (GET) — everything else is allocation-free once warm.
    /// </summary>
    public sealed class BeatClient : IDisposable, IAsyncDisposable
    {
        private readonly BeatOptions _options;
        private readonly Connection _conn;
        private byte[] _wbuf = new byte[512];
        private bool _closed;
        internal int InPool; // pool double-release guard (0/1)

        // Prepared-line cache: last single command, built+validated.
        // Strings are immutable, so an equal repeat is known-valid.
        private CmdKind _prepKind;
        private string? _prepA;
        private string? _prepB;
        private long _prepNum;
        private byte[] _prepLine = Array.Empty<byte>();
        private int _prepLen;
        private bool _prepValid;

        private BeatClient(BeatOptions options)
        {
            _options = options;
            _conn = new Connection(options.ReceiveBufferSize);
        }

        /// <summary>True after an IO/timeout/protocol failure; reconnect or discard.</summary>
        public bool IsBroken => _conn.Broken;
        public bool IsClosed => _closed;
        public BeatOptions Options => _options;

        public static async ValueTask<BeatClient> ConnectAsync(
            BeatOptions options, CancellationToken ct = default)
        {
            if (options == null) throw new ArgumentNullException(nameof(options));
            var client = new BeatClient(options.Clone());
            await client.DialAsync(ct).ConfigureAwait(false);
            return client;
        }

        public static ValueTask<BeatClient> ConnectAsync(
            string addr, CancellationToken ct = default) =>
            ConnectAsync(new BeatOptions { Addr = addr }, ct);

        /// <summary>Dial with bounded backoff. Retries dialing only.</summary>
        public static async ValueTask<BeatClient> ConnectWithBackoffAsync(
            BeatOptions options, BeatBackoff? backoff = null, CancellationToken ct = default)
        {
            backoff ??= BeatBackoff.Default;
            Exception? last = null;
            for (int attempt = 0; attempt < Math.Max(1, backoff.Attempts); attempt++)
            {
                ct.ThrowIfCancellationRequested();
                try { return await ConnectAsync(options, ct).ConfigureAwait(false); }
                catch (Exception ex) when (BeatErrors.DialRetryable(ex))
                {
                    last = ex;
                    if (attempt + 1 < backoff.Attempts)
                        await Task.Delay(backoff.DelayFor(attempt), ct).ConfigureAwait(false);
                }
            }
            throw last ?? BeatException.Closed("client");
        }

        private async ValueTask DialAsync(CancellationToken ct)
        {
            // Connect timeout shares the per-operation deadline.
            using (var timeout = TimeoutSource(ct, out var token))
            {
                try
                {
                    var transport = await Dialer.DialAsync(_options, token)
                        .ConfigureAwait(false);
                    _conn.Attach(transport);
                }
                catch (OperationCanceledException) when (!ct.IsCancellationRequested)
                {
                    throw new BeatException(BeatErrorKind.Timeout, "beat: connect timed out");
                }
            }
        }

        /// <summary>
        /// Redial after a failure, with backoff. Never replays the
        /// failed operation. Keeps options (including mTLS identity).
        /// </summary>
        public async ValueTask ReconnectAsync(
            BeatBackoff? backoff = null, CancellationToken ct = default)
        {
            if (_closed) throw BeatException.Closed("client");
            backoff ??= BeatBackoff.Default;
            _conn.CloseTransport();
            Exception? last = null;
            for (int attempt = 0; attempt < Math.Max(1, backoff.Attempts); attempt++)
            {
                ct.ThrowIfCancellationRequested();
                try { await DialAsync(ct).ConfigureAwait(false); return; }
                catch (Exception ex) when (BeatErrors.DialRetryable(ex))
                {
                    last = ex;
                    if (attempt + 1 < backoff.Attempts)
                        await Task.Delay(backoff.DelayFor(attempt), ct).ConfigureAwait(false);
                }
            }
            throw last ?? BeatException.Closed("client");
        }

        // Linked timeout source, or null when no deadline applies
        // (the hot path: no allocation, no timer).
        private CancellationTokenSource? TimeoutSource(
            CancellationToken ct, out CancellationToken token)
        {
            if (_options.Timeout <= TimeSpan.Zero)
            {
                token = ct;
                return null;
            }
            var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(_options.Timeout);
            token = cts.Token;
            return cts;
        }

        // Map a transport failure to the taxonomy; mark broken except
        // for server -ERR (connection stays usable) and pre-send
        // validation/cancellation (nothing was sent).
        private Exception MapFailure(Exception ex, CancellationToken ct, bool sent)
        {
            switch (ex)
            {
                case BeatServerException:
                    return ex;
                case BeatException be when be.Kind == BeatErrorKind.InvalidToken:
                    return ex;
                case BeatException be when be.Kind == BeatErrorKind.Protocol:
                    _conn.MarkBroken();
                    return ex;
                case OperationCanceledException:
                    if (!sent) return ex; // pre-canceled: client stays usable
                    _conn.MarkBroken();   // stream may be desynced
                    if (ct.IsCancellationRequested) return ex;
                    return new BeatException(BeatErrorKind.Timeout,
                        "beat: operation timed out", ex);
                case SocketException se:
                    _conn.MarkBroken();
                    return new BeatException(
                        se.SocketErrorCode == SocketError.TimedOut
                            ? BeatErrorKind.Timeout : BeatErrorKind.Io,
                        "beat: io error: " + se.Message, se);
                case IOException io:
                    _conn.MarkBroken();
                    // Socket ReceiveTimeout surfaces as IOException wrapping
                    // a TimedOut SocketException on some platforms.
                    if (io.InnerException is SocketException inner &&
                        inner.SocketErrorCode == SocketError.TimedOut)
                        return new BeatException(BeatErrorKind.Timeout,
                            "beat: operation timed out", io);
                    return new BeatException(BeatErrorKind.Io,
                        "beat: io error: " + io.Message, io);
                case ObjectDisposedException:
                    _conn.MarkBroken();
                    return BeatException.Closed("client");
                case BeatException:
                    _conn.MarkBroken();
                    return ex;
                default:
                    _conn.MarkBroken();
                    return new BeatException(BeatErrorKind.Io,
                        "beat: io error: " + ex.Message, ex);
            }
        }

        private ReadOnlyMemory<byte> PrepareLine(
            CmdKind kind, string? a, string? b, long num, string[]? args)
        {
            if (args == null && _prepValid && _prepKind == kind && _prepNum == num &&
                (ReferenceEquals(_prepA, a) || _prepA == a) &&
                (ReferenceEquals(_prepB, b) || _prepB == b))
            {
                return new ReadOnlyMemory<byte>(_prepLine, 0, _prepLen);
            }
            int need = Wire.LineCapacity(kind, a, b, args);
            if (_wbuf.Length < need)
                _wbuf = new byte[Math.Max(_wbuf.Length * 2, need)];
            int len = Wire.BuildLineAt(_wbuf, 0, kind, a, b, num, args);
            if (args == null)
            {
                if (_prepLine.Length < len)
                    _prepLine = new byte[Math.Max(64, len)];
                Buffer.BlockCopy(_wbuf, 0, _prepLine, 0, len);
                _prepKind = kind; _prepA = a; _prepB = b; _prepNum = num;
                _prepLen = len; _prepValid = true;
                return new ReadOnlyMemory<byte>(_prepLine, 0, len);
            }
            return new ReadOnlyMemory<byte>(_wbuf, 0, len);
        }

        private ValueTask<Reply> ExecuteAsync(
            CmdKind kind, string? a, string? b, long num, string[]? args,
            CancellationToken ct)
        {
            // Fast path: whole operation inline, zero state machines.
            // Errors surface as a faulted ValueTask, never a sync throw.
            if (_conn.SupportsSync)
            {
                try { return new ValueTask<Reply>(ExecuteSync(kind, a, b, num, args, ct)); }
                catch (Exception ex) { return new ValueTask<Reply>(Task.FromException<Reply>(ex)); }
            }
            return ExecuteSlowAsync(kind, a, b, num, args, ct);
        }

        private Reply ExecuteSync(
            CmdKind kind, string? a, string? b, long num, string[]? args,
            CancellationToken ct)
        {
            if (_closed) throw BeatException.Closed("client");
            if (_conn.Broken)
                throw new BeatException(BeatErrorKind.Io,
                    "beat: connection is broken; call ReconnectAsync or discard the client");
            ct.ThrowIfCancellationRequested();
            var line = PrepareLine(kind, a, b, num, args);
            using (var timeout = TimeoutSource(ct, out var token))
            {
                CancellationTokenRegistration reg = default;
                if (token.CanBeCanceled)
                    reg = token.Register(static s => ((Connection)s!).MarkBroken(), _conn);
                try
                {
                    _conn.SendSync(line);
                    var reply = _conn.ReadReplySync(Wire.WantString(kind));
                    char expected = Wire.ExpectedPrefix(kind);
                    if (expected != '\0' && reply.Prefix != expected)
                        throw BeatException.Protocol(
                            "expected '" + expected + "' reply, got '" + reply.Prefix + "'");
                    return reply;
                }
                catch (Exception ex)
                {
                    if (token.IsCancellationRequested &&
                        !(ex is BeatServerException))
                    {
                        _conn.MarkBroken();
                        if (ct.IsCancellationRequested)
                            throw new OperationCanceledException(ct);
                        throw new BeatException(BeatErrorKind.Timeout,
                            "beat: operation timed out", ex);
                    }
                    throw MapFailure(ex, ct, sent: true);
                }
                finally { reg.Dispose(); }
            }
        }

        private async ValueTask<Reply> ExecuteSlowAsync(
            CmdKind kind, string? a, string? b, long num, string[]? args,
            CancellationToken ct)
        {
            if (_closed) throw BeatException.Closed("client");
            if (_conn.Broken)
                throw new BeatException(BeatErrorKind.Io,
                    "beat: connection is broken; call ReconnectAsync or discard the client");
            ct.ThrowIfCancellationRequested(); // pre-canceled sends nothing
            var line = PrepareLine(kind, a, b, num, args); // may throw InvalidToken

            using (var timeout = TimeoutSource(ct, out var token))
            {
                // Cancellation/timeout must interrupt a blocking socket:
                // closing the transport is the interrupt (and the
                // connection is dead afterwards either way).
                CancellationTokenRegistration reg = default;
                if (token.CanBeCanceled)
                    reg = token.Register(static s => ((Connection)s!).MarkBroken(), _conn);
                bool sent = false;
                try
                {
                    sent = true;
                    await _conn.SendAsync(line, token).ConfigureAwait(false);
                    var reply = await _conn.ReadReplyAsync(Wire.WantString(kind), token)
                        .ConfigureAwait(false);
                    char expected = Wire.ExpectedPrefix(kind);
                    if (expected != '\0' && reply.Prefix != expected)
                        throw BeatException.Protocol(
                            "expected '" + expected + "' reply, got '" + reply.Prefix + "'");
                    return reply;
                }
                catch (Exception ex)
                {
                    // Cancellation interrupts by closing the socket, so
                    // it can surface as IO/disposed instead of OCE.
                    if (token.IsCancellationRequested &&
                        !(ex is BeatServerException))
                    {
                        _conn.MarkBroken();
                        if (ct.IsCancellationRequested)
                            throw new OperationCanceledException(ct);
                        throw new BeatException(BeatErrorKind.Timeout,
                            "beat: operation timed out", ex);
                    }
                    throw MapFailure(ex, ct, sent);
                }
                finally { reg.Dispose(); }
            }
        }

        // ---- typed operations ----
        // Non-async wrappers: on the fast path the ValueTask is
        // already completed, so awaiting it allocates nothing.

        private static ValueTask<T> Map<T>(ValueTask<Reply> task, Func<Reply, T> f)
        {
            if (task.IsCompletedSuccessfully)
                return new ValueTask<T>(f(task.Result));
            return MapSlow(task, f);
        }

        private static async ValueTask<T> MapSlow<T>(ValueTask<Reply> task, Func<Reply, T> f) =>
            f(await task.ConfigureAwait(false));

        private static ValueTask Void(ValueTask<Reply> task)
        {
            if (task.IsCompletedSuccessfully) return default;
            return VoidSlow(task);
        }

        private static async ValueTask VoidSlow(ValueTask<Reply> task) =>
            await task.ConfigureAwait(false);

        public ValueTask PingAsync(CancellationToken ct = default) =>
            Void(ExecuteAsync(CmdKind.Ping, null, null, 0, null, ct));

        /// <summary>Value, or null when the key has no string value.</summary>
        public ValueTask<string?> GetAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Get, key, null, 0, null, ct),
                static r => r.IsNull ? null : r.Str);

        public ValueTask SetAsync(string key, string value, CancellationToken ct = default) =>
            Void(ExecuteAsync(CmdKind.Set, key, value, 0, null, ct));

        /// <summary>True iff the key existed.</summary>
        public ValueTask<bool> DelAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Del, key, null, 0, null, ct),
                static r => r.Int != 0);

        public ValueTask<long> IncrAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Incr, key, null, 0, null, ct),
                static r => r.Int);

        public ValueTask<long> IncrByAsync(string key, long delta, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.IncrBy, key, null, delta, null, ct),
                static r => r.Int);

        public ValueTask<long> DecrAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Decr, key, null, 0, null, ct),
                static r => r.Int);

        public ValueTask AddSetAsync(string key, string member, CancellationToken ct = default) =>
            Void(ExecuteAsync(CmdKind.AddSet, key, member, 0, null, ct));

        public ValueTask<bool> HasSetAsync(string key, string member, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.HasSet, key, member, 0, null, ct),
                static r => r.Int != 0);

        /// <summary>True iff the member was present and removed.</summary>
        public ValueTask<bool> DelSetAsync(string key, string member, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.DelSet, key, member, 0, null, ct),
                static r => r.Int != 0);

        public ValueTask<long> CardAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Card, key, null, 0, null, ct),
                static r => r.Int);

        public ValueTask<string[]> MembersAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Members, key, null, 0, null, ct),
                static r => r.Members ?? Array.Empty<string>());

        /// <summary>True iff the key existed. Seconds 0 deletes immediately.</summary>
        public ValueTask<bool> ExpireAsync(string key, long seconds, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Expire, key, null, seconds, null, ct),
                static r => r.Int != 0);

        /// <summary>-2 no such key, -1 no expiry, else seconds remaining.</summary>
        public ValueTask<long> TtlAsync(string key, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Ttl, key, null, 0, null, ct),
                static r => r.Int);

        /// <summary>Local subscribers the message was queued to.</summary>
        public ValueTask<long> PublishAsync(string channel, string message, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Publish, channel, message, 0, null, ct),
                static r => r.Int);

        /// <summary>
        /// Send any protocol verb; the reply is parsed generically
        /// (+/$/:/*). New server commands work without an SDK update;
        /// a server without the verb surfaces its -ERR as
        /// <see cref="BeatServerException"/>, never a local fake.
        /// </summary>
        public ValueTask<BeatResult> CommandAsync(
            string name, string[] args, CancellationToken ct = default) =>
            Map(ExecuteAsync(CmdKind.Generic, name, null, 0,
                args ?? Array.Empty<string>(), ct),
                static r => ToResult(CmdKind.Generic, r));

        public ValueTask<BeatResult> CommandAsync(string name, CancellationToken ct = default) =>
            CommandAsync(name, Array.Empty<string>(), ct);

        private static BeatResult ToResult(CmdKind kind, Reply r)
        {
            var result = new BeatResult { Ok = true, Int = r.Int, Members = r.Members };
            if (r.Prefix == '$')
                result.Value = r.IsNull ? null : r.Str;
            else if (r.Prefix == '+')
                result.Value = r.Str ?? (kind == CmdKind.Ping ? "PONG" : "OK");
            return result;
        }

        // ---- pipeline ----

        /// <summary>
        /// One write, N replies in order, into caller-owned results
        /// (zero allocation once warm). Per-command outcomes: a server
        /// -ERR fails only that command; an IO/timeout failure fails
        /// the unanswered tail (those writes may or may not have
        /// applied — never replayed). Invalid tokens throw before
        /// anything is sent (batch building already validated).
        /// Returns the number of commands answered OK.
        /// </summary>
        public ValueTask<int> PipelineIntoAsync(
            BeatBatch batch, BeatResult[] results, CancellationToken ct = default)
        {
            if (_conn.SupportsSync)
            {
                try { return new ValueTask<int>(PipelineIntoSync(batch, results, ct)); }
                catch (Exception ex) { return new ValueTask<int>(Task.FromException<int>(ex)); }
            }
            return PipelineIntoSlowAsync(batch, results, ct);
        }

        private int PipelineIntoSync(
            BeatBatch batch, BeatResult[] results, CancellationToken ct)
        {
            if (batch == null) throw new ArgumentNullException(nameof(batch));
            if (results == null) throw new ArgumentNullException(nameof(results));
            if (results.Length < batch.Count)
                throw new ArgumentException("results array smaller than batch", nameof(results));
            if (_closed) throw BeatException.Closed("client");
            if (_conn.Broken)
                throw new BeatException(BeatErrorKind.Io,
                    "beat: connection is broken; call ReconnectAsync or discard the client");
            ct.ThrowIfCancellationRequested();
            if (batch.Count == 0) return 0;
            for (int i = 0; i < batch.Count; i++) results[i] = default;

            using (var timeout = TimeoutSource(ct, out var token))
            {
                CancellationTokenRegistration reg = default;
                if (token.CanBeCanceled)
                    reg = token.Register(static s => ((Connection)s!).MarkBroken(), _conn);
                int ok = 0;
                try
                {
                    _conn.SendSync(batch.Bytes);
                    ok = _conn.FillPipelineSync(batch, results);
                    return ok;
                }
                catch (Exception ex)
                {
                    Exception mapped;
                    if (token.IsCancellationRequested)
                    {
                        _conn.MarkBroken();
                        mapped = ct.IsCancellationRequested
                            ? (Exception)new OperationCanceledException(ct)
                            : new BeatException(BeatErrorKind.Timeout,
                                "beat: operation timed out", ex);
                    }
                    else mapped = MapFailure(ex, ct, sent: true);
                    var beatEx = mapped as BeatException
                        ?? new BeatException(BeatErrors.KindOf(mapped), mapped.Message, mapped);
                    for (int i = 0; i < batch.Count; i++)
                        if (!results[i].Ok && results[i].Error == null)
                            results[i] = BeatResult.Fail(beatEx);
                    if (mapped is OperationCanceledException && ct.IsCancellationRequested)
                        throw mapped;
                    return ok;
                }
                finally { reg.Dispose(); }
            }
        }

        private async ValueTask<int> PipelineIntoSlowAsync(
            BeatBatch batch, BeatResult[] results, CancellationToken ct)
        {
            if (batch == null) throw new ArgumentNullException(nameof(batch));
            if (results == null) throw new ArgumentNullException(nameof(results));
            if (results.Length < batch.Count)
                throw new ArgumentException("results array smaller than batch", nameof(results));
            if (_closed) throw BeatException.Closed("client");
            if (_conn.Broken)
                throw new BeatException(BeatErrorKind.Io,
                    "beat: connection is broken; call ReconnectAsync or discard the client");
            ct.ThrowIfCancellationRequested();
            if (batch.Count == 0) return 0;
            for (int i = 0; i < batch.Count; i++) results[i] = default;

            using (var timeout = TimeoutSource(ct, out var token))
            {
                CancellationTokenRegistration reg = default;
                if (token.CanBeCanceled)
                    reg = token.Register(static s => ((Connection)s!).MarkBroken(), _conn);
                int ok = 0;
                try
                {
                    await _conn.SendAsync(batch.Bytes, token).ConfigureAwait(false);
                    for (int i = 0; i < batch.Count; i++)
                    {
                        var kind = batch.KindAt(i);
                        try
                        {
                            var reply = await _conn.ReadReplyAsync(
                                Wire.WantString(kind), token).ConfigureAwait(false);
                            char expected = Wire.ExpectedPrefix(kind);
                            if (expected != '\0' && reply.Prefix != expected)
                                throw BeatException.Protocol(
                                    "expected '" + expected + "' reply, got '" +
                                    reply.Prefix + "'");
                            results[i] = ToResult(kind, reply);
                            ok++;
                        }
                        catch (BeatServerException serverEx)
                        {
                            results[i] = BeatResult.Fail(serverEx);
                        }
                    }
                    return ok;
                }
                catch (Exception ex)
                {
                    Exception mapped;
                    if (token.IsCancellationRequested)
                    {
                        _conn.MarkBroken();
                        mapped = ct.IsCancellationRequested
                            ? (Exception)new OperationCanceledException(ct)
                            : new BeatException(BeatErrorKind.Timeout,
                                "beat: operation timed out", ex);
                    }
                    else mapped = MapFailure(ex, ct, sent: true);
                    var beatEx = mapped as BeatException
                        ?? new BeatException(BeatErrors.KindOf(mapped), mapped.Message, mapped);
                    // Fill every slot not yet answered.
                    for (int i = 0; i < batch.Count; i++)
                        if (!results[i].Ok && results[i].Error == null)
                            results[i] = BeatResult.Fail(beatEx);
                    if (mapped is OperationCanceledException && ct.IsCancellationRequested)
                        throw mapped;
                    return ok;
                }
                finally { reg.Dispose(); }
            }
        }

        /// <summary>Pipeline with a freshly allocated results array.</summary>
        public async ValueTask<BeatResult[]> PipelineAsync(
            BeatBatch batch, CancellationToken ct = default)
        {
            var results = new BeatResult[batch.Count];
            await PipelineIntoAsync(batch, results, ct).ConfigureAwait(false);
            return results;
        }

        /// <summary>Pipeline from command structs (builds a batch for you).</summary>
        public async ValueTask<BeatResult[]> PipelineAsync(
            IReadOnlyList<BeatCommand> commands, CancellationToken ct = default)
        {
            var batch = new BeatBatch();
            foreach (var cmd in commands) batch.Add(cmd);
            return await PipelineAsync(batch, ct).ConfigureAwait(false);
        }

        public void Dispose()
        {
            _closed = true;
            _conn.Dispose();
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return default;
        }
    }
}
