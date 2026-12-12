package beat

import (
	"context"
	"sync/atomic"
)

// Context/deadline patterns. Every operation has a *Context twin
// (PingContext, GetContext, PipelineIntoContext, ...), and
// ConnectContext bounds dialing + the TLS handshake.
//
// Semantics, stated plainly:
//   - ctx already done before the call: nothing is sent, ctx.Err()
//     is returned, the client stays usable.
//   - ctx fires mid-operation: the connection is interrupted
//     (socket shutdown on the fast path, deadline expiry on the
//     net.Conn/TLS path), ctx.Err() is returned, and the client is
//     closed — the reply stream can no longer be trusted to be in
//     sync. Release it to a Pool (discarded) or Reconnect it.
//     A write interrupted this way may or may not have applied,
//     exactly like a timeout.
//   - Options.Timeout still applies independently; whichever fires
//     first wins.
//
// The non-context methods are untouched and keep the measured fast
// path; context methods pay one watcher goroutine per call.

// runContext executes fn under ctx with the semantics above.
func (c *Client) runContext(ctx context.Context, fn func() error) error {
	if ctx == nil || ctx.Done() == nil {
		return fn()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// state: 0 running, 1 finished, 2 interrupted by ctx.
	var state int32
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			if atomic.CompareAndSwapInt32(&state, 0, 2) {
				c.interrupt()
			}
		case <-done:
		}
	}()
	err := fn()
	if atomic.CompareAndSwapInt32(&state, 0, 1) {
		close(done)
		return err
	}
	close(done)
	c.closed = true
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	return err
}

func (c *Client) PingContext(ctx context.Context) error {
	return c.runContext(ctx, c.Ping)
}

func (c *Client) GetContext(ctx context.Context, key string) (string, bool, error) {
	var v string
	var found bool
	err := c.runContext(ctx, func() error {
		var e error
		v, found, e = c.Get(key)
		return e
	})
	return v, found, err
}

// GetBytesContext is GetBytes under ctx (see runContext semantics).
func (c *Client) GetBytesContext(ctx context.Context, key string, buf []byte) ([]byte, bool, error) {
	var found bool
	out := buf
	err := c.runContext(ctx, func() error {
		var e error
		out, found, e = c.GetBytes(key, buf)
		return e
	})
	return out, found, err
}

func (c *Client) SetContext(ctx context.Context, key, value string) error {
	return c.runContext(ctx, func() error { return c.Set(key, value) })
}

func (c *Client) DelContext(ctx context.Context, key string) (bool, error) {
	var existed bool
	err := c.runContext(ctx, func() error {
		var e error
		existed, e = c.Del(key)
		return e
	})
	return existed, err
}

func (c *Client) IncrContext(ctx context.Context, key string) (int64, error) {
	var total int64
	err := c.runContext(ctx, func() error {
		var e error
		total, e = c.Incr(key)
		return e
	})
	return total, err
}

func (c *Client) AddSetContext(ctx context.Context, key, member string) error {
	return c.runContext(ctx, func() error { return c.AddSet(key, member) })
}

func (c *Client) HasSetContext(ctx context.Context, key, member string) (bool, error) {
	var present bool
	err := c.runContext(ctx, func() error {
		var e error
		present, e = c.HasSet(key, member)
		return e
	})
	return present, err
}

// PipelineContext is Pipeline under ctx. On mid-pipeline
// cancellation it returns the results received so far plus ctx.Err().
func (c *Client) PipelineContext(ctx context.Context, cmds []Cmd) ([]Result, error) {
	return c.PipelineIntoContext(ctx, cmds, make([]Result, len(cmds)))
}

// PipelineIntoContext is PipelineInto under ctx.
func (c *Client) PipelineIntoContext(ctx context.Context, cmds []Cmd, results []Result) ([]Result, error) {
	var out []Result
	err := c.runContext(ctx, func() error {
		var e error
		out, e = c.PipelineInto(cmds, results)
		return e
	})
	if err != nil && out == nil {
		// Cancellation before/without partial results.
		return nil, err
	}
	return out, err
}
