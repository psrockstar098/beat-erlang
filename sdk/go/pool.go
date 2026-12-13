package beat

import (
	"context"
	"errors"
	"sync"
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
	mu      sync.Mutex
	idle    []*Client
	waiters []*poolWaiter // FIFO; Release hands off to the head only
	total   int           // idle + checked out + dialing, never over size
	size    int
	shut    bool
	dial    func(ctx context.Context) (*Client, error)
	ping    bool
	closed  chan struct{}
	once    sync.Once
}

// poolWaiter is one blocked Acquire. ch receives the handed-off
// client, or nil meaning "state changed, retry" (slot freed,
// pool closed). Buffered so Release never blocks.
type poolWaiter struct {
	ch chan *Client
}

var poolWaiterPool = sync.Pool{New: func() any {
	return &poolWaiter{ch: make(chan *Client, 1)}
}}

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
			p.mu.Lock()
			p.idle = append(p.idle, c)
			p.total++
			p.mu.Unlock()
		}
	}
	return p, nil
}

// wakeOneLocked hands c (or nil = retry) to the head waiter.
// Returns false when nobody is waiting. Caller holds mu.
func (p *Pool) wakeOneLocked(c *Client) bool {
	if len(p.waiters) == 0 {
		return false
	}
	w := p.waiters[0]
	p.waiters[0] = nil
	p.waiters = p.waiters[1:]
	if len(p.waiters) == 0 {
		p.waiters = p.waiters[:0]
	}
	w.ch <- c
	return true
}

// Acquire checks out a client, blocking until one is free, ctx is
// done, or the pool is closed (ErrClosed). Pair every successful
// Acquire with Release, or use Do.
func (p *Pool) Acquire(ctx context.Context) (*Client, error) {
	return p.acquire(ctx, true)
}

// TryAcquire is Acquire without blocking: ErrPoolExhausted when all
// Size clients are checked out. Dialing a fresh client (when the
// pool has a free slot but no idle client) still blocks on connect.
func (p *Pool) TryAcquire(ctx context.Context) (*Client, error) {
	return p.acquire(ctx, false)
}

func (p *Pool) acquire(ctx context.Context, block bool) (*Client, error) {
	pinged := false
	for {
		p.mu.Lock()
		if p.shut {
			p.mu.Unlock()
			return nil, ErrClosed
		}
		if n := len(p.idle); n > 0 {
			c := p.idle[n-1]
			p.idle[n-1] = nil
			p.idle = p.idle[:n-1]
			p.mu.Unlock()
			if c.IsClosed() {
				_ = c.Close()
				p.discard()
				continue
			}
			if p.ping && !pinged {
				pinged = true
				if err := c.PingContext(ctx); err != nil {
					_ = c.Close()
					p.discard()
					continue
				}
			}
			return c, nil
		}
		if p.total < p.size {
			p.total++
			p.mu.Unlock()
			c, err := p.dial(ctx)
			if err != nil {
				p.discard()
				return nil, err
			}
			return c, nil
		}
		if !block {
			p.mu.Unlock()
			return nil, ErrPoolExhausted
		}
		w := poolWaiterPool.Get().(*poolWaiter)
		p.waiters = append(p.waiters, w)
		p.mu.Unlock()
		if ctx.Done() == nil && !p.ping {
			// No cancellation possible: wait on hand-off/close only.
			select {
			case c := <-w.ch:
				poolWaiterPool.Put(w)
				if c == nil {
					continue
				}
				if c.IsClosed() {
					_ = c.Close()
					p.discard()
					continue
				}
				return c, nil
			case <-p.closed:
				p.mu.Lock()
				queued := false
				for i, x := range p.waiters {
					if x == w {
						p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
						queued = true
						break
					}
				}
				p.mu.Unlock()
				if !queued {
					if c := <-w.ch; c != nil {
						_ = c.Close()
						p.discard()
					}
				}
				poolWaiterPool.Put(w)
				return nil, ErrClosed
			}
		}
		select {
		case c := <-w.ch:
			poolWaiterPool.Put(w)
			if c == nil {
				continue // slot freed / pool closed: re-check state
			}
			if c.IsClosed() {
				_ = c.Close()
				p.discard()
				continue
			}
			if p.ping && !pinged {
				pinged = true
				if err := c.PingContext(ctx); err != nil {
					_ = c.Close()
					p.discard()
					continue
				}
			}
			return c, nil
		case <-ctx.Done():
			p.mu.Lock()
			for i, x := range p.waiters {
				if x == w {
					p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
					p.mu.Unlock()
					poolWaiterPool.Put(w)
					return nil, ctx.Err()
				}
			}
			p.mu.Unlock()
			// Already dequeued: a hand-off is in flight. Take it
			// and put the client back so it is not lost.
			if c := <-w.ch; c != nil {
				p.Release(c)
			}
			poolWaiterPool.Put(w)
			return nil, ctx.Err()
		case <-p.closed:
			// Close wakes every waiter with nil; loop re-checks
			// shut and returns ErrClosed. But if our waiter was
			// already handed a client, that send wins the race
			// below via the ch case on the next iteration only
			// if we stay queued — instead drain here.
			p.mu.Lock()
			queued := false
			for i, x := range p.waiters {
				if x == w {
					p.waiters = append(p.waiters[:i], p.waiters[i+1:]...)
					queued = true
					break
				}
			}
			p.mu.Unlock()
			if !queued {
				if c := <-w.ch; c != nil {
					_ = c.Close()
					p.discard()
				}
			}
			poolWaiterPool.Put(w)
			return nil, ErrClosed
		}
	}
}

// discard drops one slot (broken client / failed dial) and wakes
// waiters so a replacement can be dialed.
func (p *Pool) discard() {
	p.mu.Lock()
	p.total--
	p.wakeOneLocked(nil)
	p.mu.Unlock()
}

// Release returns a client to the pool. A broken or closed client is
// discarded (its replacement is dialed lazily). Releasing a client
// not from this pool, or releasing twice, is a programming error.
func (p *Pool) Release(c *Client) {
	if c == nil {
		return
	}
	p.mu.Lock()
	if p.shut || c.IsClosed() {
		p.total--
		p.wakeOneLocked(nil)
		p.mu.Unlock()
		_ = c.Close()
		return
	}
	if p.wakeOneLocked(c) {
		p.mu.Unlock()
		return
	}
	p.idle = append(p.idle, c)
	p.mu.Unlock()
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
		p.mu.Lock()
		p.shut = true
		close(p.closed)
		idle := p.idle
		p.idle = nil
		p.total -= len(idle)
		for p.wakeOneLocked(nil) {
		}
		p.mu.Unlock()
		for _, c := range idle {
			_ = c.Close()
		}
	})
}

// Size returns the pool bound; Idle returns clients currently idle
// (for metrics/health endpoints).
func (p *Pool) Size() int { return p.size }
func (p *Pool) Idle() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}
