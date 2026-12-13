package beat

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// Prepared pipeline/batch execute repeatedly with owned and
// borrowed results; borrowed values are correct at return time.
func TestPreparedPipelineBatch(t *testing.T) {
	addr := startMock(t)
	c, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	pk := fmt.Sprintf("pk-%d", time.Now().UnixNano())
	pc := pk + "-ctr"
	if err := c.Set(pk, "pv"); err != nil {
		t.Fatal(err)
	}
	cmds := []Cmd{Get(pk), Incr(pc), Get(pk)}
	prep, err := c.PreparePipeline(cmds)
	if err != nil {
		t.Fatal(err)
	}
	if prep.Len() != 3 {
		t.Fatalf("Len=%d", prep.Len())
	}
	res := make([]Result, 3)
	for i := 0; i < 3; i++ {
		out, err := c.ExecPrepared(prep, res)
		if err != nil {
			t.Fatal(err)
		}
		if out[0].Value != "pv" || out[2].Value != "pv" || out[1].Total != int64(i+1) {
			t.Fatalf("iter %d: %+v", i, out)
		}
	}
	// Owned values survive later operations.
	owned := out0Value(t, c, prep, res)
	if err := c.Set(pk, "changed"); err != nil {
		t.Fatal(err)
	}
	if owned != "pv" {
		t.Fatalf("owned value mutated: %q", owned)
	}
	if err := c.Set(pk, "pv"); err != nil {
		t.Fatal(err)
	}
	batch, err := c.PrepareBatch(cmds)
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.ExecPreparedBorrowed(batch, res)
	if err != nil {
		t.Fatal(err)
	}
	if out[0].Value != "pv" || string(out[2].Bytes) != "pv" {
		t.Fatalf("borrowed batch: %+v", out)
	}
	// PipelineIntoBorrowed + automatic prepared cache.
	out, err = c.PipelineIntoBorrowed(cmds, res)
	if err != nil || out[0].Value != "pv" {
		t.Fatalf("PipelineIntoBorrowed: %v %+v", err, out)
	}
	out, err = c.PipelineInto(cmds, res)
	if err != nil || out[0].Value != "pv" {
		t.Fatalf("PipelineInto cached: %v %+v", err, out)
	}
	// GetView borrowed.
	v, found, err := c.GetView(pk)
	if err != nil || !found || v != "pv" {
		t.Fatalf("GetView: %q %v %v", v, found, err)
	}
	v, found, err = c.GetView(pk)
	if err != nil || !found || v != "pv" {
		t.Fatalf("GetView cached: %q %v %v", v, found, err)
	}
	if _, found, err = c.GetView("missing-key"); err != nil || found {
		t.Fatalf("GetView miss: %v %v", found, err)
	}
}

func out0Value(t *testing.T, c *Client, prep *Prepared, res []Result) string {
	t.Helper()
	out, err := c.ExecPrepared(prep, res)
	if err != nil {
		t.Fatal(err)
	}
	return out[0].Value
}

// Mux must survive past Options.Timeout (dial/negotiation bound
// only) and Submit after Close must return, not hang.
func TestMuxTimeoutAndClose(t *testing.T) {
	addr := startMock(t)
	m, err := DialMux(addr, MuxOptions{Options: Options{Timeout: 300 * time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Set("mk", "mv"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(700 * time.Millisecond)
	v, found, err := m.Get("mk")
	if err != nil || !found || v != "mv" {
		t.Fatalf("mux after timeout window: %q %v %v", v, found, err)
	}
	// Concurrent submits through the ring/pool path.
	var wg sync.WaitGroup
	errs := make(chan error, 50)
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				v, found, err := m.Get("mk")
				if err != nil || !found || v != "mv" {
					errs <- fmt.Errorf("%q %v %v", v, found, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	_ = m.Close()
	done := make(chan error, 1)
	go func() {
		_, _, err := m.Get("mk")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("submit after close: want error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("submit after close hung")
	}
}

// Pool bound holds under concurrency; typed helpers work.
func TestPoolBoundAndHelpers(t *testing.T) {
	addr := startMock(t)
	pool, err := NewPool(PoolOptions{Addr: addr, Size: 4, Prewarm: true,
		Options: Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only}})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	ctx := context.Background()
	if err := pool.Set(ctx, "poolk", "poolv"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				v, found, err := pool.Get(ctx, "poolk")
				if err != nil || !found || v != "poolv" {
					errs <- fmt.Errorf("%q %v %v", v, found, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if pool.Idle() > 4 {
		t.Fatalf("idle %d over size", pool.Idle())
	}
	// TryAcquire exhaustion: hold all 4, fifth must fail.
	var held []*Client
	for i := 0; i < 4; i++ {
		c, err := pool.TryAcquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, c)
	}
	if _, err := pool.TryAcquire(ctx); err != ErrPoolExhausted {
		t.Fatalf("TryAcquire exhausted: %v", err)
	}
	for _, c := range held {
		pool.Release(c)
	}
}

// Dedicated v2 subscription delivers without any other op on the
// connection (reader goroutine), and Close ends it cleanly.
func TestSubscriptionV2Delivery(t *testing.T) {
	addr := startMock(t)
	sub, err := Subscribe(context.Background(), addr,
		Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only}, "winchan", false)
	if err != nil {
		t.Fatal(err)
	}
	pub, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	for i := 0; i < 20; i++ {
		if _, err := pub.Publish("winchan", "hello"); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		select {
		case m := <-sub.Messages():
			if m.Channel != "winchan" || string(m.Message) != "hello" {
				t.Fatalf("msg %+v", m)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("delivery %d timed out", i)
		}
	}
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case _, ok := <-sub.Messages():
		if ok {
			// drain any stragglers until close
			for range sub.Messages() {
			}
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Messages not closed after Close")
	}
}
