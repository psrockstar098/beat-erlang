package beat

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// Pool is a bounded pool of Clients for concurrent use. A Client is
// not safe for concurrent use; the pool hands each checked-out client
// to exactly one goroutine. This is the recommended pattern for a
// server handling concurrent requests: size the pool to the
// concurrency you want against beat-erlang (each in-flight operation
// holds one connection). Pooled clients use the netpoller by
// default: a pool is the many-goroutines shape, and measured
// 2026-12-13 the blocking-fd transport loses there (thread wakeups
// under contention) while it wins for sequential clients. Set
// Options.ForceFastPath to opt pooled clients back onto the fd
// fast path for a known-small, latency-first pool.
//
// Broken clients (IO/timeout/protocol failure, or explicit Close)
// are discarded on Release and replaced lazily on the next Acquire;
// the pool never retries an operation for you.
type Pool struct {
	// idle holds free clients; a nil entry is a wake-up sentinel
	// left when a client was discarded, so a blocked acquirer
	// retries and dials the replacement. One channel op per
	// acquire/release on the hot path.
	idle   chan *Client
	total  atomic.Int64 // live clients (idle + checked out + dialing)
	size   int
	shut   atomic.Bool
	dial   func(ctx context.Context) (*Client, error)
	ping   bool
	closed chan struct{}
	once   sync.Once
}

// PoolOptions configures NewPool. Set Addr (plus Options) for the
// normal case, or Dial for full control (tests, custom TLS, ...).
type PoolOptions struct {
	// Addr is the server host:port. Ignored when Dial is set.
	Addr string
	// Options are passed to ConnectOptions for each pooled client.
	Options Options
	// Size bounds checked-out clients (default 8 when <= 0).
	Size int
	// Dial creates one client. Optional; overrides Addr/Options.
	Dial func(ctx context.Context) (*Client, error)
	// Prewarm dials Size clients up front (fail fast at startup
	// instead of on first request). Default lazy.
	Prewarm bool
	// PingOnAcquire validates an idle client with PING before
	// handing it out, discarding and redialing once if it fails.
	// Costs one round trip per checkout; off by default because a
	// dead idle connection otherwise surfaces as a typed IO error
	// on first use and is then discarded by Release.
	PingOnAcquire bool
}

// NewPool creates a pool. With Prewarm it dials immediately and
// fails (closing anything dialed) if the server is unreachable.
func NewPool(opts PoolOptions) (*Pool, error) {
	size := opts.Size
	if size <= 0 {
		size = 8
	}
	dial := opts.Dial
	if dial == nil {
		if opts.Addr == "" {
			return nil, errors.New("beat: PoolOptions needs Addr or Dial")
		}
		addr, o := opts.Addr, opts.Options
		if !o.ForceFastPath && !o.FastPath {
			o.NoFastPath = true
		}
		dial = func(ctx context.Context) (*Client, error) {
			return ConnectContext(ctx, addr, o)
		}
	}
	p := &Pool{
		idle:   make(chan *Client, size),
		size:   size,
		closed: make(chan struct{}),
		dial:   dial,
		ping:   opts.PingOnAcquire,
	}
	if opts.Prewarm {
		for i := 0; i < size; i++ {
			c, err := dial(context.Background())
			if err != nil {
				p.Close()
				return nil, err
			}
			p.total.Add(1)
			p.idle <- c
		}
	}
	return p, nil
}

// Acquire checks out a client, blocking until one is free, ctx is
// done, or the pool is closed (ErrClosed). Pair every successful
// Acquire with Release, or use Do.
func (p *Pool) Acquire(ctx context.Context) (*Client, error) {
	return p.acquire(ctx, true)
}

// TryAcquire is Acquire without blocking: ErrPoolExhausted when all
// Size clients are checked out. Dialing a fresh client (when the
// pool is below its bound but has no idle client) still blocks on
// connect.
func (p *Pool) TryAcquire(ctx context.Context) (*Client, error) {
	return p.acquire(ctx, false)
}

func (p *Pool) acquire(ctx context.Context, block bool) (*Client, error) {
	pinged := false
	// take validates an idle client; ok=false means retry.
	take := func(c *Client) (*Client, bool) {
		if c == nil {
			return nil, false // discard sentinel
		}
		if c.IsClosed() {
			_ = c.Close()
			p.total.Add(-1)
			return nil, false
		}
		if p.ping && !pinged {
			pinged = true
			if err := c.PingContext(ctx); err != nil {
				_ = c.Close()
				p.total.Add(-1)
				return nil, false
			}
		}
		return c, true
	}
	for {
		if p.shut.Load() {
			return nil, ErrClosed
		}
		// Fast path: idle client, or dial while below bound.
		select {
		case c := <-p.idle:
			if c2, ok := take(c); ok {
				return c2, nil
			}
			continue
		default:
		}
		if t := p.total.Load(); t < int64(p.size) && p.total.CompareAndSwap(t, t+1) {
			c, err := p.dial(ctx)
			if err != nil {
				p.total.Add(-1)
				p.wake()
				return nil, err
			}
			if p.shut.Load() {
				_ = c.Close()
				p.total.Add(-1)
				return nil, ErrClosed
			}
			return c, nil
		}
		if !block {
			return nil, ErrPoolExhausted
		}
		// Block until a release (client or sentinel), ctx, Close.
		if ctx.Done() == nil {
			select {
			case c := <-p.idle:
				if c2, ok := take(c); ok {
					return c2, nil
				}
			case <-p.closed:
				return nil, ErrClosed
			}
		} else {
			select {
			case c := <-p.idle:
				if c2, ok := take(c); ok {
					return c2, nil
				}
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-p.closed:
				return nil, ErrClosed
			}
		}
	}
}

// wake leaves a sentinel so one blocked acquirer retries (used
// after a discard/dial failure frees bound headroom).
func (p *Pool) wake() {
	select {
	case p.idle <- nil:
	default:
	}
}

// Release returns a client to the pool. A broken or closed client is
// discarded (its replacement is dialed lazily). Releasing a client
// not from this pool, or releasing twice, is a programming error.
func (p *Pool) Release(c *Client) {
	if c == nil {
		return
	}
	if p.shut.Load() || c.IsClosed() {
		_ = c.Close()
		p.total.Add(-1)
		if !p.shut.Load() {
			p.wake()
		}
		return
	}
	p.idle <- c
	if p.shut.Load() {
		// Close may have drained idle before this send landed:
		// reclaim and close one idle client so none leaks.
		select {
		case c2 := <-p.idle:
			if c2 != nil {
				_ = c2.Close()
				p.total.Add(-1)
			}
		default:
		}
	}
}

// Do acquires a client, runs fn with it, and releases it. The
// ergonomic default for request handlers:
//
//	err := pool.Do(ctx, func(c *beat.Client) error {
//		return c.Set("k", "v")
//	})
func (p *Pool) Do(ctx context.Context, fn func(c *Client) error) error {
	c, err := p.Acquire(ctx)
	if err != nil {
		return err
	}
	defer p.Release(c)
	return fn(c)
}

// Typed helpers: acquire, run one op, release. Same semantics as
// the Client methods; the client returns to the pool even on error
// (broken clients are discarded by Release).

func (p *Pool) Get(ctx context.Context, key string) (string, bool, error) {
	c, err := p.Acquire(ctx)
	if err != nil {
		return "", false, err
	}
	defer p.Release(c)
	return c.Get(key)
}

func (p *Pool) Set(ctx context.Context, key, value string) error {
	c, err := p.Acquire(ctx)
	if err != nil {
		return err
	}
	defer p.Release(c)
	return c.Set(key, value)
}

func (p *Pool) Incr(ctx context.Context, key string) (int64, error) {
	c, err := p.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer p.Release(c)
	return c.Incr(key)
}

func (p *Pool) Ping(ctx context.Context) error {
	c, err := p.Acquire(ctx)
	if err != nil {
		return err
	}
	defer p.Release(c)
	return c.Ping()
}

// Close shuts the pool: idle clients are closed immediately,
// checked-out clients are closed when released, and further
// Acquire calls return ErrClosed. Safe to call more than once.
func (p *Pool) Close() {
	p.once.Do(func() {
		p.shut.Store(true)
		close(p.closed)
		for {
			select {
			case c := <-p.idle:
				if c != nil {
					_ = c.Close()
				}
			default:
				return
			}
		}
	})
}

// Size returns the pool bound; Idle returns clients currently idle
// (for metrics/health endpoints).
func (p *Pool) Size() int { return p.size }
func (p *Pool) Idle() int { return len(p.idle) }
