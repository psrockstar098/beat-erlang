package beat

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

// Unit tests for the pattern layer (no server needed). Integration
// coverage against a real server lives in beat_test.go.

func TestKindTaxonomy(t *testing.T) {
	cases := []struct {
		err  error
		kind ErrorKind
	}{
		{nil, KindOK},
		{ErrInvalidToken, KindInvalidToken},
		{&ServerError{Message: "x"}, KindServer},
		{fmt.Errorf("%w: boom", ErrIO), KindIO},
		{fmt.Errorf("%w: boom", ErrTimeout), KindTimeout},
		{os.ErrDeadlineExceeded, KindTimeout},
		{ErrClosed, KindClosed},
		{ErrProtocol, KindProtocol},
		{ErrPoolExhausted, KindPoolExhausted},
		{fmt.Errorf("%w: boom", ErrTLS), KindTLS},
		{context.Canceled, KindCanceled},
		{context.DeadlineExceeded, KindTimeout},
		{errors.New("other"), KindUnknown},
	}
	for _, tc := range cases {
		if got := Kind(tc.err); got != tc.kind {
			t.Errorf("Kind(%v) = %v, want %v", tc.err, got, tc.kind)
		}
	}
	// wrapIO preserves the underlying error and tags the kind.
	err := wrapIO(os.ErrDeadlineExceeded)
	if !errors.Is(err, ErrTimeout) || !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Errorf("wrapIO(timeout) = %v", err)
	}
	err = wrapIO(errors.New("conn reset"))
	if !errors.Is(err, ErrIO) || Kind(err) != KindIO {
		t.Errorf("wrapIO(io) = %v", err)
	}
	if wrapIO(ErrInvalidToken) != ErrInvalidToken {
		t.Errorf("wrapIO must pass typed errors through")
	}
	if !DialRetryable(wrapIO(errors.New("refused"))) ||
		DialRetryable(fmt.Errorf("%w: verify", ErrTLS)) ||
		DialRetryable(&ServerError{Message: "x"}) {
		t.Errorf("DialRetryable classification wrong")
	}
	// Kind strings match the shared taxonomy tokens.
	if KindPoolExhausted.String() != "pool_exhausted" ||
		KindInvalidToken.String() != "invalid_token" {
		t.Errorf("kind strings drifted from C taxonomy")
	}
}

func TestBackoffDelayBounds(t *testing.T) {
	b := DefaultBackoff().normalized()
	if d := b.delay(1); d < 75*time.Millisecond || d > 125*time.Millisecond {
		t.Errorf("delay(1) = %v, want ~100ms ±25%%", d)
	}
	if d := b.delay(20); d > 6250*time.Millisecond {
		t.Errorf("delay(20) = %v, want capped ~5s +jitter", d)
	}
	zero := Backoff{}.normalized()
	if zero.MaxAttempts != 1 {
		t.Errorf("zero Backoff must mean single attempt, got %d", zero.MaxAttempts)
	}
}

// pipeClient builds a Client over net.Pipe; the peer end is returned
// so the test can play server (or stay silent).
func pipeClient() (*Client, net.Conn) {
	a, b := net.Pipe()
	return &Client{conn: a, fd: -1, wbuf: make([]byte, 0, 64)}, b
}

func TestPoolExhaustedAndDiscard(t *testing.T) {
	dials := 0
	pool, err := NewPool(PoolOptions{
		Size: 1,
		Dial: func(ctx context.Context) (*Client, error) {
			dials++
			c, peer := pipeClient()
			go func() { // minimal server: +PONG to anything
				buf := make([]byte, 64)
				for {
					if _, err := peer.Read(buf); err != nil {
						return
					}
					_, _ = peer.Write([]byte("+PONG\n"))
				}
			}()
			return c, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := context.Background()
	c1, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.TryAcquire(ctx); !errors.Is(err, ErrPoolExhausted) {
		t.Fatalf("TryAcquire full pool: %v", err)
	}
	// Acquire with a short ctx times out instead of blocking forever.
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, err := pool.Acquire(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Acquire ctx timeout: %v", err)
	}
	if err := c1.Ping(); err != nil {
		t.Fatalf("pooled ping: %v", err)
	}
	pool.Release(c1)
	if pool.Idle() != 1 {
		t.Fatalf("idle = %d, want 1", pool.Idle())
	}
	// Broken client is discarded on release, replaced on acquire.
	c2, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c2.closed = true
	pool.Release(c2)
	c3, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dials != 2 {
		t.Fatalf("dials = %d, want 2 (broken replaced)", dials)
	}
	pool.Release(c3)
	// Do helper.
	if err := pool.Do(ctx, func(c *Client) error { return c.Ping() }); err != nil {
		t.Fatalf("pool Do: %v", err)
	}
}

func TestContextCancelMidOperation(t *testing.T) {
	c, peer := pipeClient()
	defer peer.Close()
	// Peer reads the command but never replies.
	go func() {
		buf := make([]byte, 64)
		_, _ = peer.Read(buf)
	}()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	err := c.PingContext(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("PingContext cancel: %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("cancel took too long: %v", time.Since(start))
	}
	if !c.IsClosed() {
		t.Fatalf("client must be closed after mid-op cancel")
	}
	_ = c.Close()
}

func TestContextAlreadyDoneSendsNothing(t *testing.T) {
	c, peer := pipeClient()
	defer peer.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.PingContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled: %v", err)
	}
	if c.IsClosed() {
		t.Fatalf("pre-canceled call must leave client usable")
	}
}
