package beat

import (
	"context"
	"math/rand"
	"time"
)

// Reconnect patterns. The SDK never retries an operation: a failed
// write may or may not have applied, and silently replaying it could
// double-apply INCR/ADDSET. What is safe to retry is dialing, so
// reconnect support is exactly that, opt-in and explicit:
//
//   - DialWithBackoff: connect with bounded exponential backoff.
//   - Client.Reconnect: redial a broken client in place (same addr
//     and Options it was connected with), then the caller decides
//     whether to re-issue the failed operation.
//   - Pool: broken clients are discarded and replaced lazily, which
//     is reconnect for the concurrent case.
//
// Typical single-client loop:
//
//	for {
//		err := c.Set(k, v)
//		if err == nil { break }
//		if !beat.DialRetryable(err) { return err } // server/token error
//		if err := c.Reconnect(ctx, beat.DefaultBackoff()); err != nil {
//			return err
//		}
//		// loop re-issues Set: safe here because SET is idempotent.
//		// For INCR, check the value first or accept the ambiguity.
//	}

// Backoff bounds dial retries. The zero value means a single
// attempt (no retry). Use DefaultBackoff() for sane retry bounds.
type Backoff struct {
	// MaxAttempts is the total number of dial attempts (>= 1).
	// <= 1 means no retry.
	MaxAttempts int
	// Initial is the first sleep between attempts (default 100ms
	// when retrying and unset).
	Initial time.Duration
	// Max caps the sleep (default 5s when retrying and unset).
	Max time.Duration
	// Multiplier grows the sleep each attempt (default 2).
	Multiplier float64
	// Jitter is the randomization fraction, 0..1: each sleep is
	// scaled by a uniform factor in [1-Jitter, 1+Jitter]. Spreads
	// reconnect storms when many clients drop at once.
	Jitter float64
	// OnRetry, if set, is called before each retry sleep with the
	// failed attempt number (1-based), its error, and the sleep.
	OnRetry func(attempt int, err error, delay time.Duration)
}

// DefaultBackoff returns bounded exponential backoff for dialing:
// up to 5 attempts, 100ms doubling to a 5s cap, ±25% jitter.
func DefaultBackoff() Backoff {
	return Backoff{
		MaxAttempts: 5,
		Initial:     100 * time.Millisecond,
		Max:         5 * time.Second,
		Multiplier:  2,
		Jitter:      0.25,
	}
}

func (b Backoff) normalized() Backoff {
	if b.MaxAttempts < 1 {
		b.MaxAttempts = 1
	}
	if b.Initial <= 0 {
		b.Initial = 100 * time.Millisecond
	}
	if b.Max <= 0 {
		b.Max = 5 * time.Second
	}
	if b.Multiplier < 1 {
		b.Multiplier = 2
	}
	if b.Jitter < 0 {
		b.Jitter = 0
	}
	if b.Jitter > 1 {
		b.Jitter = 1
	}
	return b
}

// delay returns the sleep after failed attempt n (1-based).
func (b Backoff) delay(n int) time.Duration {
	d := float64(b.Initial)
	for i := 1; i < n; i++ {
		d *= b.Multiplier
		if d >= float64(b.Max) {
			d = float64(b.Max)
			break
		}
	}
	if d > float64(b.Max) {
		d = float64(b.Max)
	}
	if b.Jitter > 0 {
		d *= 1 - b.Jitter + 2*b.Jitter*rand.Float64()
	}
	return time.Duration(d)
}

// DialWithBackoff connects, retrying only dial failures that
// DialRetryable accepts (IO/timeout), with bounded backoff. TLS
// verification failures and context cancellation stop immediately.
// It never retries an operation, only the connection itself.
func DialWithBackoff(ctx context.Context, addr string, opts Options, policy Backoff) (*Client, error) {
	policy = policy.normalized()
	var lastErr error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		c, err := ConnectContext(ctx, addr, opts)
		if err == nil {
			return c, nil
		}
		lastErr = err
		if attempt == policy.MaxAttempts || !DialRetryable(err) {
			return nil, err
		}
		d := policy.delay(attempt)
		if policy.OnRetry != nil {
			policy.OnRetry(attempt, err, d)
		}
		t := time.NewTimer(d)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, ctx.Err()
		case <-t.C:
		}
	}
	return nil, lastErr
}

// Reconnect redials this client in place with the addr and Options
// it was originally connected with, using bounded dial backoff.
// The old connection is closed first. Prepared-line caches are
// kept (they are connection-independent). On failure the client
// stays closed and Reconnect may be called again.
//
// Reconnect does not replay the operation that failed: whether
// re-issuing it is safe is the caller's decision (idempotent SET /
// GET / HASSET yes; INCR / DEL need a check first).
func (c *Client) Reconnect(ctx context.Context, policy Backoff) error {
	if c.addr == "" {
		return ErrClosed
	}
	_ = c.closeTransport()
	c.closed = true
	c.lo, c.hi = 0, 0
	nc, err := DialWithBackoff(ctx, c.addr, c.opts, policy)
	if err != nil {
		return err
	}
	c.conn, c.fd = nc.conn, nc.fd
	c.fastSlot = nc.fastSlot // budget slot moves with the transport
	c.deadlineAt = nc.deadlineAt
	c.wire, c.v2, c.hello = nc.wire, nc.v2, nc.hello
	c.fastSlot = nc.fastSlot
	c.inLo, c.inHi = 0, 0
	c.closed = false
	// Redial + HELLO done; restore subscriptions, then the hook.
	// Writes are never replayed.
	if err := c.resubscribe(); err != nil {
		c.closed = true
		return err
	}
	if c.opts.OnReconnect != nil {
		if err := c.opts.OnReconnect(c); err != nil {
			return err
		}
	}
	return nil
}
