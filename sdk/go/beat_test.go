package beat_test

import (
	"errors"
	"os"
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
	if err := c.Set("bad key", "v"); !errors.Is(err, beat.ErrInvalidToken) {
		t.Fatalf("invalid token: %v", err)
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
	if _, _, err := c.GetBytes("bad key", buf); !errors.Is(err, beat.ErrInvalidToken) {
		t.Fatalf("getbytes invalid token: %v", err)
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
}
