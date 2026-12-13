package beat_test

import (
	"bytes"
	"context"
	"os"
	"testing"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

// Hash / channels / publish / subscribe / HELLO 2 parity with
// the JS SDK. Skips when no server is reachable.
func TestHashPubSubHello2(t *testing.T) {
	addr := os.Getenv("BEAT_ADDR")
	if addr == "" {
		addr = "127.0.0.1:5555"
	}
	c, err := beat.Connect(addr, 5*time.Second)
	if err != nil {
		t.Skipf("no server at %s: %v", addr, err)
	}
	defer c.Close()

	if isNew, err := c.HSet("sdk-h", "name", "alice"); err != nil || !isNew {
		// Field may exist from a prior run; overwrite is fine.
		if err != nil {
			t.Fatalf("hset: %v", err)
		}
	}
	if isNew, err := c.HSet("sdk-h", "name", "bob"); err != nil || (c.Proto() == 1 && isNew) {
		// v2 HSET replies OK (no is-new bit); v1 replies :1/:0.
		t.Fatalf("hset existing: isNew=%v err=%v", isNew, err)
	}
	if v, found, err := c.HGet("sdk-h", "name"); err != nil || !found || v != "bob" {
		t.Fatalf("hget: %q %v %v", v, found, err)
	}
	if n, err := c.HIncrBy("sdk-h", "count", 5); err != nil || n < 5 {
		t.Fatalf("hincrby: %d %v", n, err)
	}
	if n, err := c.HLen("sdk-h"); err != nil || n < 2 {
		t.Fatalf("hlen: %d %v", n, err)
	}
	all, err := c.HGetAll("sdk-h")
	if err != nil || all["name"] != "bob" {
		t.Fatalf("hgetall: %v %v", all, err)
	}
	if _, err := c.HIncrBy("sdk-h", "name", 1); err == nil {
		t.Fatalf("hincrby non-integer: want error")
	}
	if removed, err := c.HDel("sdk-h", "name"); err != nil || !removed {
		t.Fatalf("hdel: %v %v", removed, err)
	}
	if err := c.AddSet("sdk-ms", "a"); err != nil {
		t.Fatal(err)
	}
	if members, err := c.Members("sdk-ms"); err != nil || len(members) == 0 {
		t.Fatalf("members: %v %v", members, err)
	}
	if err := c.Set("sdk-exp", "v"); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.Expire("sdk-exp", 60); err != nil || !ok {
		t.Fatalf("expire: %v %v", ok, err)
	}

	// Subscribe (pattern) + publish + channels.
	sub, err := beat.Subscribe(context.Background(), addr,
		beat.Options{Timeout: 5 * time.Second}, "sdk-room:*", true)
	if err != nil {
		t.Fatalf("psubscribe: %v", err)
	}
	exact, err := beat.Subscribe(context.Background(), addr,
		beat.Options{Timeout: 5 * time.Second}, "sdk-room:1", false)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	chans, err := c.Channels("sdk-room:*")
	if err != nil || len(chans) != 1 || chans[0] != "sdk-room:1" {
		t.Fatalf("channels: %v %v", chans, err)
	}
	if _, err := c.Publish("sdk-room:1", "hello"); err != nil {
		t.Fatalf("publish: %v", err)
	}
	for _, s := range []*beat.Subscription{sub, exact} {
		select {
		case m := <-s.Messages():
			if m.Channel != "sdk-room:1" || string(m.Message) != "hello" {
				t.Fatalf("delivery: %q %q", m.Channel, m.Message)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no delivery")
		}
	}
	_ = sub.Close()
	_ = exact.Close()

	// HELLO 2 binary round-trip.
	c2, err := beat.ConnectOptions(addr,
		beat.Options{Timeout: 5 * time.Second, Protocol: 2})
	if err != nil {
		t.Fatalf("hello2 connect: %v", err)
	}
	defer c2.Close()
	payload := []byte{0, 1, 10, 32, 255, 65}
	if err := c2.SetBytes([]byte("sdk-bin"), payload); err != nil {
		t.Fatalf("set bytes: %v", err)
	}
	got, found, err := c2.GetKeyBytes([]byte("sdk-bin"), nil)
	if err != nil || !found || !bytes.Equal(got, payload) {
		t.Fatalf("get bytes: %v %v %v", got, found, err)
	}
	if err := c2.SetBytes([]byte("sdk-bin"), []byte{}); err != nil {
		t.Fatalf("set empty: %v", err)
	}
	got, found, err = c2.GetKeyBytes([]byte("sdk-bin"), nil)
	if err != nil || !found || len(got) != 0 {
		t.Fatalf("get empty: %v %v %v", got, found, err)
	}
}

// Auto-select: many default clients must all work (fast path
// caps at 256, the rest use netpoller) with no flag.
func TestManyClientsDefault(t *testing.T) {
	addr := os.Getenv("BEAT_ADDR")
	if addr == "" {
		addr = "127.0.0.1:5555"
	}
	probe, err := beat.Connect(addr, 5*time.Second)
	if err != nil {
		t.Skipf("no server at %s: %v", addr, err)
	}
	_ = probe.Close()
	clients := make([]*beat.Client, 0, 300)
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()
	for i := 0; i < 300; i++ {
		c, err := beat.Connect(addr, 5*time.Second)
		if err != nil {
			t.Fatalf("connect %d: %v", i, err)
		}
		clients = append(clients, c)
	}
	for i, c := range clients {
		if err := c.Ping(); err != nil {
			t.Fatalf("ping %d: %v", i, err)
		}
	}
}
