package beat

import (
	"bufio"
	"context"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Mock line server for fast-path budget tests: PING -> +PONG,
// anything else -> +OK (QUIT included, so Close completes).
func mockServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}
					reply := "+OK\n"
					if strings.HasPrefix(line, "PING") {
						reply = "+PONG\n"
					}
					if _, err := conn.Write([]byte(reply)); err != nil {
						return
					}
				}
			}(conn)
		}
	}()
	return ln.Addr().String()
}

func withBudget(t *testing.T, n int) {
	t.Helper()
	old := FastPathBudget()
	SetFastPathBudget(n)
	t.Cleanup(func() { SetFastPathBudget(old) })
	if live := FastPathLive(); live != 0 {
		t.Fatalf("FastPathLive = %d at test start, want 0 (leaked slot)", live)
	}
}

func TestFastPathBudgetAutoSwitch(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fast path is Linux-only")
	}
	addr := mockServer(t)
	withBudget(t, 2)

	var clients []*Client
	for i := 0; i < 5; i++ {
		c, err := Connect(addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, c)
		if err := c.Ping(); err != nil {
			t.Fatalf("client %d ping: %v", i, err)
		}
	}
	// First 2 take the blocking fd; the rest auto-switch to netpoller
	// and still work.
	for i, c := range clients {
		if want := i < 2; c.FastPath() != want {
			t.Errorf("client %d FastPath = %v, want %v", i, c.FastPath(), want)
		}
	}
	if live := FastPathLive(); live != 2 {
		t.Fatalf("FastPathLive = %d, want 2", live)
	}
	// Closing a fast client frees its slot for the next connect.
	_ = clients[0].Close()
	if live := FastPathLive(); live != 1 {
		t.Fatalf("after close FastPathLive = %d, want 1", live)
	}
	c, err := Connect(addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !c.FastPath() {
		t.Errorf("connect after slot freed must take fast path")
	}
	_ = c.Close()
	_ = c.Close() // double close must not double-release the slot
	if live := FastPathLive(); live != 1 {
		t.Fatalf("after double close FastPathLive = %d, want 1", live)
	}
	for _, cl := range clients[1:] {
		_ = cl.Close()
	}
	if live := FastPathLive(); live != 0 {
		t.Fatalf("final FastPathLive = %d, want 0", live)
	}
}

func TestFastPathForceAndDisable(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fast path is Linux-only")
	}
	addr := mockServer(t)
	withBudget(t, 0) // budget exhausted for everyone

	c, err := Connect(addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if c.FastPath() {
		t.Errorf("budget 0: client must use netpoller")
	}
	_ = c.Close()

	forced, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, ForceFastPath: true})
	if err != nil {
		t.Fatal(err)
	}
	if !forced.FastPath() {
		t.Errorf("ForceFastPath must override exhausted budget")
	}
	if live := FastPathLive(); live != 1 {
		t.Fatalf("FastPathLive = %d, want 1 (forced counts)", live)
	}
	_ = forced.Close()

	// NoFastPath wins over ForceFastPath.
	np, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, NoFastPath: true, ForceFastPath: true})
	if err != nil {
		t.Fatal(err)
	}
	if np.FastPath() {
		t.Errorf("NoFastPath must win over ForceFastPath")
	}
	_ = np.Close()
	if live := FastPathLive(); live != 0 {
		t.Fatalf("final FastPathLive = %d, want 0", live)
	}
}

func TestFastPathReconnectKeepsSlotAccounting(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fast path is Linux-only")
	}
	addr := mockServer(t)
	withBudget(t, 1)

	c, err := Connect(addr, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !c.FastPath() {
		t.Fatal("first client must be fast")
	}
	if err := c.Reconnect(context.Background(), Backoff{}); err != nil {
		t.Fatal(err)
	}
	if !c.FastPath() {
		t.Errorf("reconnected client must re-take the freed slot")
	}
	if live := FastPathLive(); live != 1 {
		t.Fatalf("FastPathLive = %d, want 1 (no leak/double-count)", live)
	}
	if err := c.Ping(); err != nil {
		t.Fatalf("ping after reconnect: %v", err)
	}
	_ = c.Close()
	if live := FastPathLive(); live != 0 {
		t.Fatalf("final FastPathLive = %d, want 0", live)
	}
}

func TestFastPathConcurrentConnectBudget(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("fast path is Linux-only")
	}
	addr := mockServer(t)
	withBudget(t, 8)

	const n = 64
	clients := make([]*Client, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c, err := Connect(addr, 5*time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			clients[i] = c
		}(i)
	}
	wg.Wait()
	fast := 0
	for _, c := range clients {
		if c == nil {
			continue
		}
		if c.FastPath() {
			fast++
		}
		if err := c.Ping(); err != nil {
			t.Errorf("ping: %v", err)
		}
	}
	if fast != 8 {
		t.Errorf("fast clients = %d, want exactly budget 8", fast)
	}
	for _, c := range clients {
		if c != nil {
			_ = c.Close()
		}
	}
	if live := FastPathLive(); live != 0 {
		t.Fatalf("final FastPathLive = %d, want 0", live)
	}
}

func TestDefaultFastPathBudgetBounds(t *testing.T) {
	if n := defaultFastPathBudget(); n < 4 || n > 32 {
		t.Errorf("defaultFastPathBudget = %d, want within [4,32]", n)
	}
}
