using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;

namespace Beat
{
    public sealed class BeatPoolOptions
    {
        /// <summary>Client options for dialed connections.</summary>
        public BeatOptions ClientOptions { get; set; } = new BeatOptions();
        /// <summary>Convenience "host:port" into <see cref="ClientOptions"/>.</summary>
        public string Addr
        {
            get => ClientOptions.Addr;
            set => ClientOptions.Addr = value;
        }
        /// <summary>Maximum connections (default 8).</summary>
        public int Size { get; set; } = 8;
        /// <summary>Dial all connections up front in CreateAsync.</summary>
        public bool Prewarm { get; set; }
        /// <summary>
        /// PING idle clients on checkout (one round trip; off by
        /// default — a dead idle connection otherwise surfaces as a
        /// typed IO error on first use, and the pool discards it).
        /// </summary>
        public bool PingOnAcquire { get; set; }
        /// <summary>Custom dialer (tests, custom transports).</summary>
        public Func<CancellationToken, ValueTask<BeatClient>>? Dial { get; set; }
    }

    /// <summary>
    /// Bounded pool, exclusive checkout, lazy dial, broken-client
    /// discard and lazy replacement. The pool never retries an
    /// operation. Size it to the concurrency you want against the
    /// server; each in-flight operation holds one connection.
    /// </summary>
    public sealed class BeatPool : IDisposable, IAsyncDisposable
    {
        private readonly BeatPoolOptions _options;
        private readonly SemaphoreSlim _slots;
        private readonly ConcurrentQueue<BeatClient> _idle =
            new ConcurrentQueue<BeatClient>();
        private volatile bool _disposed;

        private BeatPool(BeatPoolOptions options)
        {
            _options = options;
            _slots = new SemaphoreSlim(options.Size, options.Size);
        }

        public int Size => _options.Size;

        public static async ValueTask<BeatPool> CreateAsync(
            BeatPoolOptions options, CancellationToken ct = default)
        {
            if (options == null) throw new ArgumentNullException(nameof(options));
            if (options.Size <= 0) options.Size = 8;
            var pool = new BeatPool(options);
            if (options.Prewarm)
            {
                try
                {
                    for (int i = 0; i < options.Size; i++)
                        pool._idle.Enqueue(await pool.DialAsync(ct).ConfigureAwait(false));
                }
                catch
                {
                    pool.Dispose();
                    throw;
                }
            }
            return pool;
        }

        private ValueTask<BeatClient> DialAsync(CancellationToken ct) =>
            _options.Dial != null
                ? _options.Dial(ct)
                : BeatClient.ConnectAsync(_options.ClientOptions, ct);

        /// <summary>Check out a client; waits when the pool is full.</summary>
        public async ValueTask<BeatClient> AcquireAsync(CancellationToken ct = default)
        {
            if (_disposed) throw BeatException.Closed("pool");
            await _slots.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                if (_disposed) throw BeatException.Closed("pool");
                return await CheckoutAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                _slots.Release();
                throw;
            }
        }

        /// <summary>
        /// Non-blocking checkout; throws
        /// <see cref="BeatErrorKind.PoolExhausted"/> when full.
        /// </summary>
        public async ValueTask<BeatClient> TryAcquireAsync(CancellationToken ct = default)
        {
            if (_disposed) throw BeatException.Closed("pool");
            if (!_slots.Wait(0))
                throw new BeatException(BeatErrorKind.PoolExhausted,
                    "beat: pool exhausted");
            try
            {
                if (_disposed) throw BeatException.Closed("pool");
                return await CheckoutAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                _slots.Release();
                throw;
            }
        }

        private async ValueTask<BeatClient> CheckoutAsync(CancellationToken ct)
        {
            while (_idle.TryDequeue(out var client))
            {
                if (client.IsBroken || client.IsClosed)
                {
                    client.Dispose();
                    continue;
                }
                if (_options.PingOnAcquire)
                {
                    try { await client.PingAsync(ct).ConfigureAwait(false); }
                    catch (OperationCanceledException)
                    {
                        // Not the client's fault: put it back.
                        _idle.Enqueue(client);
                        throw;
                    }
                    catch
                    {
                        client.Dispose();
                        continue; // replace lazily below
                    }
                }
                Interlocked.Exchange(ref client.InPool, 1);
                return client;
            }
            var fresh = await DialAsync(ct).ConfigureAwait(false);
            Interlocked.Exchange(ref fresh.InPool, 1);
            return fresh;
        }

        /// <summary>
        /// Return a client. Broken/closed clients are discarded (and
        /// replaced lazily on the next checkout). Release after pool
        /// dispose is safe; double release is ignored.
        /// </summary>
        public void Release(BeatClient client)
        {
            if (client == null) return;
            if (Interlocked.Exchange(ref client.InPool, 0) == 0) return;
            if (_disposed || client.IsBroken || client.IsClosed)
                client.Dispose();
            else
                _idle.Enqueue(client);
            try { _slots.Release(); }
            catch (SemaphoreFullException) { /* pool disposed mid-release */ }
            catch (ObjectDisposedException) { /* pool disposed */ }
        }

        /// <summary>Acquire, run, release (even on failure).</summary>
        public async ValueTask<T> DoAsync<T>(
            Func<BeatClient, ValueTask<T>> work, CancellationToken ct = default)
        {
            var client = await AcquireAsync(ct).ConfigureAwait(false);
            try { return await work(client).ConfigureAwait(false); }
            finally { Release(client); }
        }

        public async ValueTask DoAsync(
            Func<BeatClient, ValueTask> work, CancellationToken ct = default)
        {
            var client = await AcquireAsync(ct).ConfigureAwait(false);
            try { await work(client).ConfigureAwait(false); }
            finally { Release(client); }
        }

        public void Dispose()
        {
            _disposed = true;
            while (_idle.TryDequeue(out var client))
                client.Dispose();
            // Checked-out clients close on Release; semaphore is left
            // for the GC so late Release calls stay safe.
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return default;
        }
    }
}
