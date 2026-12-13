package beat_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

// Integration test against a real server. Set BEAT_ADDR (default 127.0.0.1:5555);
// skips when no server is reachable.
func TestIntegration(t *testing.T) {
	addr := os.Getenv("BEAT_ADDR")
	if addr == "" {
		addr = "127.0.0.1:5555"
	}
	c, err := beat.Connect(addr, 5*time.Second)
	if err != nil {
		t.Skipf("no server at %s: %v", addr, err)
	}
	defer c.Close()

	if err := c.Ping(); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if _, found, err := c.Get("sdk-missing"); err != nil || found {
		t.Fatalf("get missing: found=%v err=%v", found, err)
	}
	if err := c.Set("sdk-k", "sdk-v"); err != nil {
		t.Fatalf("set: %v", err)
	}
	if v, found, err := c.Get("sdk-k"); err != nil || !found || v != "sdk-v" {
		t.Fatalf("get: %q found=%v err=%v", v, found, err)
	}
	if existed, err := c.Del("sdk-k"); err != nil || !existed {
		t.Fatalf("del existed: %v %v", existed, err)
	}
	if existed, err := c.Del("sdk-k"); err != nil || existed {
		t.Fatalf("del missing: %v %v", existed, err)
	}
	if _, err := c.Del("sdk-counter"); err != nil {
		t.Fatalf("counter reset: %v", err)
	}
	for i := int64(1); i <= 3; i++ {
		if total, err := c.Incr("sdk-counter"); err != nil || total != i {
			t.Fatalf("incr: total=%d want %d err=%v", total, i, err)
		}
	}
	if v, found, err := c.Get("sdk-counter"); err != nil || !found || v != "3" {
		t.Fatalf("counter decimal: %q %v %v", v, found, err)
	}
	if err := c.AddSet("sdk-set", "m1"); err != nil {
		t.Fatalf("addset: %v", err)
	}
	if present, err := c.HasSet("sdk-set", "m1"); err != nil || !present {
		t.Fatalf("hasset yes: %v %v", present, err)
	}
	if present, err := c.HasSet("sdk-set", "m2"); err != nil || present {
		t.Fatalf("hasset no: %v %v", present, err)
	}
	if c.Proto() == 1 {
		if err := c.Set("bad key", "v"); !errors.Is(err, beat.ErrInvalidToken) {
			t.Fatalf("invalid token: %v", err)
		}
	} else if err := c.Set("bad key", "v"); err != nil {
		// v2 keys are binary: a space is a legal key byte.
		t.Fatalf("v2 space key: %v", err)
	}

	res, err := c.Pipeline([]beat.Cmd{
		beat.Set("sdk-p", "one"),
		beat.Incr("sdk-counter"),
		beat.Get("sdk-p"),
		beat.Ping(),
	})
	if err != nil || len(res) != 4 {
		t.Fatalf("pipeline: %v len=%d", err, len(res))
	}
	if res[0].Err != nil || res[1].Total != 4 || !res[2].Found ||
		res[2].Value != "one" || res[3].Err != nil {
		t.Fatalf("pipeline FIFO results: %+v", res)
	}

	// GetBytes: zero-copy into a reused buffer; miss leaves buf unchanged.
	buf := make([]byte, 0, 64)
	buf, found, err := c.GetBytes("sdk-p", buf)
	if err != nil || !found || string(buf) != "one" {
		t.Fatalf("getbytes: %q found=%v err=%v", buf, found, err)
	}
	buf, found, err = c.GetBytes("sdk-missing", buf[:0])
	if err != nil || found || len(buf) != 0 {
		t.Fatalf("getbytes miss: %q found=%v err=%v", buf, found, err)
	}
	if c.Proto() == 1 {
		if _, _, err := c.GetBytes("bad key", buf); !errors.Is(err, beat.ErrInvalidToken) {
			t.Fatalf("getbytes invalid token: %v", err)
		}
	}

	// []byte variants.
	if err := c.SetBytes([]byte("sdk-b"), []byte("bv")); err != nil {
		t.Fatalf("setbytes: %v", err)
	}
	buf, found, err = c.GetKeyBytes([]byte("sdk-b"), buf[:0])
	if err != nil || !found || string(buf) != "bv" {
		t.Fatalf("getkeybytes: %q found=%v err=%v", buf, found, err)
	}
	if total, err := c.IncrBytes([]byte("sdk-bcounter")); err != nil || total < 1 {
		t.Fatalf("incrbytes: %d %v", total, err)
	}
	if err := c.AddSetBytes([]byte("sdk-bset"), []byte("m")); err != nil {
		t.Fatalf("addsetbytes: %v", err)
	}
	if present, err := c.HasSetBytes([]byte("sdk-bset"), []byte("m")); err != nil || !present {
		t.Fatalf("hassetbytes: %v %v", present, err)
	}
	if existed, err := c.DelBytes([]byte("sdk-b")); err != nil || !existed {
		t.Fatalf("delbytes: %v %v", existed, err)
	}
	if c.Proto() == 1 {
		if _, err := c.DelBytes([]byte("bad key")); !errors.Is(err, beat.ErrInvalidToken) {
			t.Fatalf("delbytes invalid token: %v", err)
		}
	}
	// Repeated same command (prepared-line cache) still correct.
	for i := 0; i < 3; i++ {
		if err := c.Set("sdk-p", "one"); err != nil {
			t.Fatalf("cache set %d: %v", i, err)
		}
		if v, found, err := c.Get("sdk-p"); err != nil || !found || v != "one" {
			t.Fatalf("cache get %d: %q %v %v", i, v, found, err)
		}
	}

	// PipelineInto: caller-owned results reused across batches.
	results := make([]beat.Result, 2)
	for round := 0; round < 2; round++ {
		results, err = c.PipelineInto([]beat.Cmd{
			beat.Set("sdk-p", "two"), beat.Get("sdk-p"),
		}, results)
		if err != nil || len(results) != 2 || results[1].Value != "two" {
			t.Fatalf("pipelineinto round %d: %+v err=%v", round, results, err)
		}
	}

	// NoFastPath (netpoller) client works too.
	c2, err := beat.ConnectOptions(addr, beat.Options{Timeout: 5 * time.Second, NoFastPath: true})
	if err != nil {
		t.Fatalf("nofastpath connect: %v", err)
	}
	defer c2.Close()
	if err := c2.Ping(); err != nil {
		t.Fatalf("nofastpath ping: %v", err)
	}
	if err := c2.Set("sdk-nf", "x"); err != nil {
		t.Fatalf("nofastpath set: %v", err)
	}
	if v, found, err := c2.Get("sdk-nf"); err != nil || !found || v != "x" {
		t.Fatalf("nofastpath get: %q %v %v", v, found, err)
	}

	// Context methods against the real server.
	ctx := context.Background()
	if err := c.SetContext(ctx, "sdk-ctx", "v"); err != nil {
		t.Fatalf("setcontext: %v", err)
	}
	if v, found, err := c.GetContext(ctx, "sdk-ctx"); err != nil || !found || v != "v" {
		t.Fatalf("getcontext: %q %v %v", v, found, err)
	}
	deadCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := c.PingContext(deadCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pingcontext canceled: %v", err)
	}
	if c.IsClosed() {
		t.Fatalf("pre-canceled context must not close client")
	}
	if err := c.Ping(); err != nil {
		t.Fatalf("ping after canceled context: %v", err)
	}

	// Batch builder + PipelineBatch with reused results.
	b := beat.NewBatch(3)
	b.Set("sdk-batch", "one").Incr("sdk-batch-counter").Get("sdk-batch")
	bres, err := c.PipelineBatch(b, nil)
	if err != nil || len(bres) != 3 || bres[2].Value != "one" {
		t.Fatalf("pipelinebatch: %+v err=%v", bres, err)
	}
	b.Reset().Get("sdk-batch")
	bres, err = c.PipelineBatch(b, bres)
	if err != nil || len(bres) != 1 || bres[0].Value != "one" {
		t.Fatalf("pipelinebatch reuse: %+v err=%v", bres, err)
	}

	// Explicit reconnect in place (dial-only retry, no replay).
	if err := c.Reconnect(ctx, beat.DefaultBackoff()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if err := c.Ping(); err != nil {
		t.Fatalf("ping after reconnect: %v", err)
	}
	if v, found, err := c.Get("sdk-batch"); err != nil || !found || v != "one" {
		t.Fatalf("get after reconnect: %q %v %v", v, found, err)
	}

	// DialWithBackoff: dead port fails as KindIO after attempts.
	fast := beat.Backoff{MaxAttempts: 2, Initial: 10 * time.Millisecond,
		Max: 20 * time.Millisecond, Multiplier: 2}
	if _, err := beat.DialWithBackoff(ctx, "127.0.0.1:1",
		beat.Options{Timeout: 500 * time.Millisecond}, fast); beat.Kind(err) != beat.KindIO {
		t.Fatalf("dialwithbackoff dead port kind: %v (%v)", beat.Kind(err), err)
	}

	// Pool: concurrent checkout, Do helper, exhausted bound.
	pool, err := beat.NewPool(beat.PoolOptions{
		Addr: addr, Size: 4, Prewarm: true,
		Options: beat.Options{Timeout: 5 * time.Second},
	})
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()
	if _, err := c.Del("sdk-pool-counter"); err != nil {
		t.Fatalf("pool counter reset: %v", err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				err := pool.Do(ctx, func(pc *beat.Client) error {
					_, err := pc.Incr("sdk-pool-counter")
					return err
				})
				if err != nil {
					t.Errorf("pool do: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if total, err := c.Incr("sdk-pool-counter"); err != nil || total != 201 {
		t.Fatalf("pool counter total=%d err=%v, want 201", total, err)
	}
}

// mTLS integration: set BEAT_TLS_ADDR, BEAT_TLS_CA, BEAT_TLS_CERT,
// BEAT_TLS_KEY (server started with --tls-cert/--tls-key/--tls-ca).
func TestIntegrationTLS(t *testing.T) {
	addr := os.Getenv("BEAT_TLS_ADDR")
	if addr == "" {
		t.Skip("BEAT_TLS_ADDR not set")
	}
	caPEM, err := os.ReadFile(os.Getenv("BEAT_TLS_CA"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("bad CA pem")
	}
	cert, err := tls.LoadX509KeyPair(os.Getenv("BEAT_TLS_CERT"),
		os.Getenv("BEAT_TLS_KEY"))
	if err != nil {
		t.Fatal(err)
	}
	c, err := beat.ConnectOptions(addr, beat.Options{
		Timeout: 5 * time.Second,
		TLS: &tls.Config{
			RootCAs:      roots,
			Certificates: []tls.Certificate{cert},
			ServerName:   "localhost",
			MinVersion:   tls.VersionTLS12,
		},
	})
	if err != nil {
		t.Fatalf("mtls connect: %v (kind %v)", err, beat.Kind(err))
	}
	defer c.Close()
	if err := c.Set("sdk-tls", "secret"); err != nil {
		t.Fatalf("mtls set: %v", err)
	}
	if v, found, err := c.Get("sdk-tls"); err != nil || !found || v != "secret" {
		t.Fatalf("mtls get: %q %v %v", v, found, err)
	}
	if err := c.Reconnect(context.Background(), beat.DefaultBackoff()); err != nil {
		t.Fatalf("mtls reconnect: %v", err)
	}
	if err := c.Ping(); err != nil {
		t.Fatalf("mtls ping after reconnect: %v", err)
	}
	// No client certificate: must not be able to run commands.
	nc, err := beat.ConnectOptions(addr, beat.Options{
		Timeout: 5 * time.Second,
		TLS: &tls.Config{
			RootCAs:    roots,
			ServerName: "localhost",
			MinVersion: tls.VersionTLS12,
		},
	})
	if err == nil {
		defer nc.Close()
		if err := nc.Ping(); err == nil {
			t.Fatalf("no-cert client ran a command over mTLS")
		}
	}
}
