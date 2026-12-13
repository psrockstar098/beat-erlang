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
// holds one connection; on the Linux fast path it also holds one OS
// thread while blocked on the reply, so Size bounds that too).
//
// Broken clients (IO/timeout/protocol failure, or explicit Close)
// are discarded on Release and replaced lazily on the next Acquire;
// the pool never retries an operation for you.
type Pool struct {
	idle   chan *Client
	slots  chan struct{}
	closed chan struct{}
	once   sync.Once
	mu     sync.Mutex // serializes Release vs Close drain
	isShut bool
	dial   func(ctx context.Context) (*Client, error)
	size   int
	ping   bool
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
		// Many-connection pools default to the netpoller path:
		// blocking-fd clients hold an OS thread each while waiting,
		// which does not scale to thousands of connections. No
		// manual NoFastPath workaround needed; small pools keep
		// the fast path. (Connect also admits fast-path clients
		// automatically up to a global cap.)
		if int64(size) > fastPathLimit() {
			o.NoFastPath = true
		}
		dial = func(ctx context.Context) (*Client, error) {
			return ConnectContext(ctx, addr, o)
		}
	}
	p := &Pool{
		idle:   make(chan *Client, size),
		slots:  make(chan struct{}, size),
		closed: make(chan struct{}),
		dial:   dial,
		size:   size,
		ping:   opts.PingOnAcquire,
	}
	for i := 0; i < size; i++ {
		p.slots <- struct{}{}
	}
	if opts.Prewarm {
		for i := 0; i < size; i++ {
			c, err := dial(context.Background())
			if err != nil {
				p.Close()
				return nil, err
			}
			p.idle <- c
		}
	}
	return p, nil
}

// Acquire checks out a client, blocking until one is free, ctx is
// done, or the pool is closed (ErrClosed). Pair every successful
// Acquire with Release, or use Do.
func (p *Pool) Acquire(ctx context.Context) (*Client, error) {
	select {
	case <-p.closed:
		return nil, ErrClosed
	default:
	}
	select {
	case <-p.slots:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.closed:
		return nil, ErrClosed
	}
	c, err := p.checkout(ctx)
	if err != nil {
		p.slots <- struct{}{}
		return nil, err
	}
	return c, nil
}

// TryAcquire is Acquire without blocking: ErrPoolExhausted when all
// Size clients are checked out. Dialing a fresh client (when the
// pool has a free slot but no idle client) still blocks on connect.
func (p *Pool) TryAcquire(ctx context.Context) (*Client, error) {
	select {
	case <-p.closed:
		return nil, ErrClosed
	default:
	}
	select {
	case <-p.slots:
	default:
		return nil, ErrPoolExhausted
	}
	c, err := p.checkout(ctx)
	if err != nil {
		p.slots <- struct{}{}
		return nil, err
	}
	return c, nil
}

// checkout runs with a slot held: reuse an idle client or dial.
func (p *Pool) checkout(ctx context.Context) (*Client, error) {
	select {
	case c := <-p.idle:
		if c.IsClosed() {
			_ = c.Close() // free the fd; dial a replacement below
			break
		}
		if p.ping {
			if err := c.PingContext(ctx); err != nil {
				_ = c.Close()
				break
			}
		}
		return c, nil
	default:
	}
	return p.dial(ctx)
}

// Release returns a client to the pool. A broken or closed client is
// discarded (its replacement is dialed lazily). Releasing a client
// not from this pool, or releasing twice, is a programming error.
func (p *Pool) Release(c *Client) {
	if c == nil {
		return
	}
	p.mu.Lock()
	if p.isShut || c.IsClosed() {
		p.mu.Unlock()
		_ = c.Close()
	} else {
		select {
		case p.idle <- c:
			p.mu.Unlock()
		default: // cannot happen with correct pairing; stay safe
			p.mu.Unlock()
			_ = c.Close()
		}
	}
	p.slots <- struct{}{}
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

// Close shuts the pool: idle clients are closed immediately,
// checked-out clients are closed when released, and further
// Acquire calls return ErrClosed. Safe to call more than once.
func (p *Pool) Close() {
	p.once.Do(func() {
		p.mu.Lock()
		p.isShut = true
		close(p.closed)
		var idle []*Client
		for {
			select {
			case c := <-p.idle:
				idle = append(idle, c)
			default:
				p.mu.Unlock()
				for _, c := range idle {
					_ = c.Close()
				}
				return
			}
		}
	})
}

// Size returns the pool bound; Idle returns clients currently idle
// (for metrics/health endpoints).
func (p *Pool) Size() int { return p.size }
func (p *Pool) Idle() int { return len(p.idle) }
