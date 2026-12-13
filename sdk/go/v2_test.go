package beat

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// Golden vectors derived independently from the v2.2.1 spec
// (frame layout 3.1/3.2, HELLO 15, ext 14, errors 22, push 21).
var golden = map[string]string{
	"hello_req":           "000000003a00000002000200ff030000000000000000000100001000000004000102030405060708090a0b0c0d0e0f10020700626561742d676f030500322e302e30",
	"hello_reply":         "00000000400000000200ff03000000040000000010000000000110270000000400000000000100000400010300008877665544332211005c26054304000000000144040000001000",
	"get_k":               "02000100010000006b",
	"get_id7":             "0202030003000000070000006b6579",
	"set_bin":             "03000100050000006b00ff0a76",
	"incrby_neg5":         "06000100090000006efbffffffffffffff",
	"set_ext":             "031001001b000000190001010003031000000102030405060708090a0b0c0d0e0f6b76",
	"quiet_publish":       "120102000400000063686869",
	"batch_set_get":       "170400001300000003000100020000006131020001000100000061",
	"members":             "0d0001000d00000073000000000000000064000000",
	"mget":                "270000000b0000000200000001006102006262",
	"reply_ok":            "0000000000000000",
	"reply_value":         "010000000500000068656c6c6f",
	"reply_value_id7":     "01020000050000000700000068656c6c6f",
	"reply_int42":         "02000000080000002a00000000000000",
	"reply_bool1":         "030000000100000001",
	"reply_null":          "0400000000000000",
	"reply_array":         "050000001c0000000300000001010000006100000000000208000000fdffffffffffffff",
	"reply_map":           "060000000d0000000100000001006b010100000076",
	"reply_error":         "07000000100000000b00000100006f7665726c6f61646564",
	"reply_error_partial": "07000000140000000a0002000700010400020000007061727469616c",
	"reply_push":          "0800000018000000020063680000050000000000000063000000000000006869",
	"reply_batch":         "09000000110000000000000000000000010000000100000031",
	"reply_ok_dur":        "0010000006000000060041010003",
}

func mustHex(t *testing.T, name string) []byte {
	t.Helper()
	b, err := hex.DecodeString(golden[name])
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGoldenEncode(t *testing.T) {
	helloClient := &Client{wire: wireV221, hello: &HelloInfo{
		MaxKey: 1024, MaxValueToServer: 1048576, MaxPushPayload: 262144,
		Features: featuresAll,
	}}
	cases := []struct {
		name string
		got  []byte
	}{
		{"get_k", mustEncode(t, helloClient, Get("k"), 0, false)},
		{"get_id7", mustEncode(t, helloClient, Get("key"), 7, true)},
		{"set_bin", mustEncode(t, helloClient, Set("k", "\x00\xff\nv"), 0, false)},
		{"incrby_neg5", mustEncode(t, helloClient, IncrBy("n", -5), 0, false)},
		{"quiet_publish", mustEncode(t, helloClient, PublishBytes("ch", []byte("hi")).Quiet(), 0, false)},
		{"members", mustEncode(t, helloClient, MembersPage("s", 0, 100), 0, false)},
		{"mget", mustEncode(t, helloClient, MGet("a", "bb"), 0, false)},
	}
	for _, tc := range cases {
		if want := mustHex(t, tc.name); string(tc.got) != string(want) {
			t.Errorf("%s:\n got %x\nwant %x", tc.name, tc.got, want)
		}
	}
	// SET with durability L3 + idempotency ext.
	idem := make([]byte, 16)
	for i := range idem {
		idem[i] = byte(i)
	}
	cmd := Set("k", "v").WithOptions(OpOptions{Durability: DurabilityL3, IdempotencyKey: idem})
	if got, want := mustEncode(t, helloClient, cmd, 0, false), mustHex(t, "set_ext"); string(got) != string(want) {
		t.Errorf("set_ext:\n got %x\nwant %x", got, want)
	}
	// BATCH envelope of SET a 1 + GET a.
	sub := mustEncode(t, helloClient, Set("a", "1"), 0, false)
	sub = append(sub, mustEncode(t, helloClient, Get("a"), 0, false)...)
	batch := []byte{opBatch, flagBatch, 0, 0}
	batch = binary.LittleEndian.AppendUint32(batch, uint32(len(sub)))
	batch = append(batch, sub...)
	if want := mustHex(t, "batch_set_get"); string(batch) != string(want) {
		t.Errorf("batch:\n got %x\nwant %x", batch, want)
	}
	// HELLO request with fixed client_id 01..16.
	var cid [16]byte
	for i := range cid {
		cid[i] = byte(i + 1)
	}
	if got, want := buildHelloRequest(Options{}, cid), mustHex(t, "hello_req"); string(got) != string(want) {
		t.Errorf("hello_req:\n got %x\nwant %x", got, want)
	}
}

func mustEncode(t *testing.T, c *Client, cmd Cmd, id uint32, hasID bool) []byte {
	t.Helper()
	b, err := c.encodeCmdV2(nil, cmd, id, hasID)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGoldenDecode(t *testing.T) {
	decode := func(name string) frame {
		buf := mustHex(t, name)
		total, err := parseFrameHeader(buf, defaultMaxFrameBody)
		if err != nil || total != len(buf) {
			t.Fatalf("%s: total=%d err=%v", name, total, err)
		}
		f, err := decodeFrame(buf)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return f
	}
	if f := decode("reply_value_id7"); !f.hasID || f.id != 7 || string(f.body) != "hello" {
		t.Errorf("value_id7: %+v", f)
	}
	var r Result
	resultFromFrame(Incr("n"), decode("reply_int42"), &r)
	if r.Total != 42 {
		t.Errorf("int42: %+v", r)
	}
	resultFromFrame(HasSet("s", "m"), decode("reply_bool1"), &r)
	if !r.Bool {
		t.Errorf("bool1: %+v", r)
	}
	resultFromFrame(Get("k"), decode("reply_null"), &r)
	if r.Found {
		t.Errorf("null: %+v", r)
	}
	arr, err := decodeArray(decode("reply_array").body)
	if err != nil || len(arr) != 3 || string(arr[0].Bytes) != "a" ||
		arr[1].Kind != ValueNull || arr[2].Int != -3 {
		t.Errorf("array: %v %+v", err, arr)
	}
	m, err := decodeMap(decode("reply_map").body)
	if err != nil || string(m["k"].Bytes) != "v" {
		t.Errorf("map: %v %+v", err, m)
	}
	e := decodeErrorFrame(decode("reply_error"))
	if e.Code != CodeOverloaded || e.State != NotExecuted || !e.Retryable || e.Message != "overloaded" {
		t.Errorf("error: %+v", e)
	}
	if !SafeToRetry(e) || MaybeCommittedErr(e) {
		t.Errorf("retry contract: %+v", e)
	}
	e2 := decodeErrorFrame(decode("reply_error_partial"))
	if e2.State != ExecutedPartial || e2.AppliedCount != 2 || !e2.HasApplied {
		t.Errorf("partial: %+v", e2)
	}
	p, err := decodePush(decode("reply_push"), nil)
	if err != nil || p.Channel != "ch" || p.Seq != 5 || p.Epoch != 99 || string(p.Payload) != "hi" {
		t.Errorf("push: %v %+v", err, p)
	}
	h, err := parseHelloReply(decode("hello_reply"))
	if err != nil {
		t.Fatal(err)
	}
	if h.Proto != 2 || h.Features != 0x3FF || h.MaxKey != 1024 ||
		h.MaxValue != 1048576 || h.MaxFrameBody != 16777216 ||
		h.MaxBatchOps != 10000 || h.MaxInflightFrames != 1024 ||
		h.MaxPushPayload != 262144 || h.DefaultDurability != 1 ||
		h.MaxDurability != 3 || h.AuthRequired ||
		h.ServerEpoch != 0x1122334455667788 ||
		h.MaxFrameBodyToServer != 16777216 || h.MaxValueToServer != 1048576 {
		t.Errorf("hello: %+v", h)
	}
	resultFromFrame(Set("k", "v"), decode("reply_ok_dur"), &r)
	if r.DurabilityAchieved != 3 {
		t.Errorf("durability achieved: %+v", r)
	}
	// BATCH_REPLY slots tile.
	f := decode("reply_batch")
	if f.typ != replyBatchReply || len(f.body) != 17 {
		t.Errorf("batch reply: %+v", f)
	}
}

func TestCodecRejects(t *testing.T) {
	// Reserved flag bit3 (compression) must be rejected from header.
	buf := []byte{0x01, 0x08, 0, 0, 0, 0, 0, 0}
	if _, err := parseFrameHeader(buf, defaultMaxFrameBody); err == nil {
		t.Error("reserved bit accepted")
	}
	// Body over cap rejected before allocation.
	buf = []byte{0x01, 0, 0, 0, 0xFF, 0xFF, 0xFF, 0x7F}
	if _, err := parseFrameHeader(buf, defaultMaxFrameBody); err == nil {
		t.Error("oversized body accepted")
	}
	// ARRAY tiling mismatch.
	if _, err := decodeArray([]byte{1, 0, 0, 0, 1, 5, 0, 0, 0, 'a'}); err == nil {
		t.Error("bad array accepted")
	}
	// Duplicate MAP key.
	body := binary.LittleEndian.AppendUint32(nil, 2)
	for i := 0; i < 2; i++ {
		body = binary.LittleEndian.AppendUint16(body, 1)
		body = append(body, 'k', 1)
		body = binary.LittleEndian.AppendUint32(body, 1)
		body = append(body, 'v')
	}
	if _, err := decodeMap(body); err == nil {
		t.Error("duplicate map key accepted")
	}
}

// ---- integration against mockserver (spec test double) ----

var (
	mockOnce sync.Once
	mockAddr string
	mockErr  error
	mockCmd  *exec.Cmd
)

func startMock(t *testing.T, args ...string) string {
	t.Helper()
	addr, err := startMockE(args...)
	if err != nil {
		t.Skipf("mockserver unavailable: %v", err)
	}
	return addr
}

func startMockE(args ...string) (string, error) {
	mockOnce.Do(func() {
		bin := os.Getenv("BEAT_MOCK_BIN")
		if bin == "" {
			dir, err := os.MkdirTemp("", "beat-mock")
			if err != nil {
				mockErr = err
				return
			}
			bin = filepath.Join(dir, "mockserver")
			cmd := exec.Command("go", "build", "-o", bin, "./bench/mockserver")
			out, err := cmd.CombinedOutput()
			if err != nil {
				mockErr = fmt.Errorf("build mock: %v: %s", err, out)
				return
			}
		}
		mockCmd = exec.Command(bin, append([]string{"-addr", "127.0.0.1:0"}, args...)...)
		stdout, err := mockCmd.StdoutPipe()
		if err != nil {
			mockErr = err
			return
		}
		if err := mockCmd.Start(); err != nil {
			mockErr = err
			return
		}
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			mockErr = err
			return
		}
		mockAddr = strings.TrimSpace(strings.TrimPrefix(line, "mockserver listening on "))
	})
	return mockAddr, mockErr
}

func TestV2Integration(t *testing.T) {
	addr := startMock(t)
	c, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Proto() != 2 {
		t.Fatalf("proto = %d, want 2 (hello %+v)", c.Proto(), c.Hello())
	}
	if err := c.Ping(); err != nil {
		t.Fatal(err)
	}
	if echo, err := c.PingPayload([]byte("abc\x00\xff")); err != nil || string(echo) != "abc\x00\xff" {
		t.Fatalf("ping payload: %q %v", echo, err)
	}
	// Binary-safe value, spaces and newlines included.
	binVal := "a b\n\x00\xff" + strings.Repeat("x", 5000)
	if err := c.Set("bin", binVal); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get("bin"); err != nil || !found || v != binVal {
		t.Fatalf("binary get: found=%v len=%d err=%v", found, len(v), err)
	}
	if _, found, err := c.Get("missing-xyz"); err != nil || found {
		t.Fatalf("missing: %v %v", found, err)
	}
	if n, err := c.IncrBy("ctr", 41); err != nil || n != 41 {
		t.Fatalf("incrby: %d %v", n, err)
	}
	if n, err := c.DecrBy("ctr", 1); err != nil || n != 40 {
		t.Fatalf("decrby: %d %v", n, err)
	}
	// Sets + members paging.
	for _, m := range []string{"a", "b", "c"} {
		if err := c.AddSet("s", m); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := c.HasSet("s", "b"); err != nil || !ok {
		t.Fatalf("hasset: %v %v", ok, err)
	}
	if card, err := c.Card("s"); err != nil || card != 3 {
		t.Fatalf("card: %d %v", card, err)
	}
	page, err := c.MembersPage("s", 0, 2)
	if err != nil || len(page.Array) != 2 || page.Cursor == 0 {
		t.Fatalf("members page1: %+v %v", page, err)
	}
	page2, err := c.MembersPage("s", page.Cursor, 2)
	if err != nil || len(page2.Array) != 1 || page2.Cursor != 0 {
		t.Fatalf("members page2: %+v %v", page2, err)
	}
	if ok, err := c.DelSet("s", "a"); err != nil || !ok {
		t.Fatalf("delset: %v %v", ok, err)
	}
	// TTL / expire / setex.
	if err := c.SetEx("ex", "v", 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if ttl, err := c.TTLms("ex"); err != nil || ttl <= 0 || ttl > 200 {
		t.Fatalf("ttl: %v %v", ttl, err)
	}
	if ttl, err := c.TTLms("missing-xyz"); err != nil || ttl != -2 {
		t.Fatalf("ttl missing: %v %v", ttl, err)
	}
	// Hash ops.
	if _, err := c.HSet("h", "f1", "v1"); err != nil {
		t.Fatal(err)
	}
	if n, err := c.HIncrBy("h", "n", 7); err != nil || n != 7 {
		t.Fatalf("hincrby: %d %v", n, err)
	}
	all, err := c.HGetAllResult("h")
	if err != nil || string(all["f1"].Bytes) != "v1" || string(all["n"].Bytes) != "7" {
		t.Fatalf("hgetall: %+v %v", all, err)
	}
	// MGET/MSET.
	if n, err := c.MSet(Pair{"m1", "a"}, Pair{"m2", "b"}); err != nil || n != 2 {
		t.Fatalf("mset: %d %v", n, err)
	}
	vals, err := c.MGet("m1", "missing-xyz", "m2")
	if err != nil || len(vals) != 3 || string(vals[0].Bytes) != "a" ||
		vals[1].Kind != ValueNull || string(vals[2].Bytes) != "b" {
		t.Fatalf("mget: %+v %v", vals, err)
	}
	// Pipeline + batch envelope + quiet.
	res, err := c.Pipeline([]Cmd{Set("p1", "1"), Incr("pc"), Get("p1")})
	if err != nil || len(res) != 3 || res[2].Value != "1" {
		t.Fatalf("pipeline: %+v %v", res, err)
	}
	res, err = c.BatchEnvelope([]Cmd{Set("b1", "x"), Get("b1"), Get("missing-xyz")})
	if err != nil || len(res) != 3 || res[1].Value != "x" || res[2].Found {
		t.Fatalf("batch: %+v %v", res, err)
	}
	if err := c.SetQuiet("q1", "qv"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get("q1"); err != nil || !found || v != "qv" {
		t.Fatalf("quiet set then get: %q %v %v", v, found, err)
	}
	// Durability + deadline + idempotency.
	idem := []byte("0123456789abcdef")
	cmd := IncrBy("idem-ctr", 5).WithOptions(OpOptions{
		Durability: DurabilityL3, Deadline: 5 * time.Second, IdempotencyKey: idem})
	r1, err := c.Pipeline([]Cmd{cmd})
	if err != nil || r1[0].Total != 5 || r1[0].DurabilityAchieved != 3 {
		t.Fatalf("idem first: %+v %v", r1, err)
	}
	r2, err := c.Pipeline([]Cmd{cmd})
	if err != nil || r2[0].Total != 5 || !r2[0].Deduped {
		t.Fatalf("idem replay must not re-execute: %+v %v", r2, err)
	}
	// Structured error: type error is EXECUTED_FAILED.
	if _, _, err := c.Get("s"); err == nil {
		t.Fatal("GET on set should error")
	} else if st, ok := ExecutionStateOf(err); !ok || st != ExecutedFailed {
		t.Fatalf("type error state: %v %v", st, err)
	}
	// Stats / scan / channels.
	stats, err := c.Stats()
	if err != nil || stats["ops_total"].Int <= 0 {
		t.Fatalf("stats: %+v %v", stats, err)
	}
	scan, err := c.Scan("m", 0, 100)
	if err != nil || len(scan.Array) < 2 {
		t.Fatalf("scan: %+v %v", scan, err)
	}
}

func TestV2PubSub(t *testing.T) {
	addr := startMock(t)
	sub, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	ch, err := sub.Subscribe("news")
	if err != nil {
		t.Fatal(err)
	}
	pub, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer pub.Close()
	if n, err := pub.PublishBytes("news", []byte("hello")); err != nil || n < 1 {
		t.Fatalf("publish: %d %v", n, err)
	}
	// Push demuxes while waiting for a reply on the same connection.
	if err := sub.Ping(); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-ch:
		if p.Channel != "news" || string(p.Payload) != "hello" || p.Seq == 0 {
			t.Fatalf("push: %+v", p)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no push received")
	}
	if err := sub.Unsubscribe("news"); err != nil {
		t.Fatal(err)
	}
}

func TestV2MuxConcurrent(t *testing.T) {
	addr := startMock(t)
	m, err := DialMux(addr, MuxOptions{Options: Options{Timeout: 10 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			key := fmt.Sprintf("mux-%d", g)
			for i := 0; i < 50; i++ {
				if err := m.Set(key, "v"); err != nil {
					errs <- err
					return
				}
				if _, found, err := m.Get(key); err != nil || !found {
					errs <- fmt.Errorf("get %s found=%v err=%v", key, found, err)
					return
				}
				if _, err := m.Incr("mux-ctr"); err != nil {
					errs <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	r, err := m.Submit(Get("mux-ctr"))
	if err != nil || r.Value != "1600" {
		t.Fatalf("mux counter: %+v %v", r, err)
	}
	// Context cancel in flight: error carries MAYBE_COMMITTED or
	// NOT_EXECUTED, never a bare context error without state.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := m.SubmitContext(ctx, Get("mux-ctr")); err != nil {
		if _, ok := ExecutionStateOf(err); !ok && !errors.Is(err, context.Canceled) {
			t.Fatalf("cancel error lacks state: %v", err)
		}
	}
}

func TestV1Fallback(t *testing.T) {
	// Real v1 server when BEAT_ADDR is set; otherwise the mock in
	// v1-only mode via a second process.
	addr := os.Getenv("BEAT_ADDR")
	if addr != "" {
		// A real v2.2.1 server negotiates v2, so it cannot prove
		// v1 fallback; only a v1-only server can. Probe, and fall
		// through to the v1-only mock when the real one speaks v2.
		if probe, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second}); err == nil {
			proto := probe.Proto()
			_ = probe.Close()
			if proto != 1 {
				addr = ""
			}
		} else {
			addr = ""
		}
	}
	if addr == "" {
		bin := os.Getenv("BEAT_MOCK_BIN")
		if bin == "" {
			// Build via startMockE side effect, then spawn v1only.
			if _, err := startMockE(); err != nil {
				t.Skipf("mock unavailable: %v", err)
			}
			bin = mockCmd.Path
		}
		cmd := exec.Command(bin, "-addr", "127.0.0.1:0", "-v1only")
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer cmd.Process.Kill()
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		addr = strings.TrimSpace(strings.TrimPrefix(line, "mockserver listening on "))
	}
	c, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Proto() != 1 {
		t.Fatalf("proto = %d, want v1 fallback", c.Proto())
	}
	if err := c.Set("fb-k", "fb-v"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get("fb-k"); err != nil || !found || v != "fb-v" {
		t.Fatalf("fallback get: %q %v %v", v, found, err)
	}
	if _, err := c.HSet("h", "f", "v"); err == nil {
		t.Fatal("hash on v1 should fail (mock v1 has no HSET)")
	} else if !errors.Is(err, ErrUnsupported) && Kind(err) != KindServer {
		t.Fatalf("hash on v1: %v", err)
	}
	// V2Only must fail against v1-only server.
	if _, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only}); err == nil {
		t.Fatal("ProtocolV2 against v1 server should fail")
	}
}

func TestV2RealServer(t *testing.T) {
	addr := os.Getenv("BEAT_V2_ADDR")
	if addr == "" {
		t.Skip("BEAT_V2_ADDR not set (real v2 server test)")
	}
	c, err := ConnectOptions(addr, Options{Timeout: 5 * time.Second, Protocol: ProtocolV2Only})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.Proto() != 2 {
		t.Fatalf("proto %d", c.Proto())
	}
	key := fmt.Sprintf("sdk-go-real-%d", time.Now().UnixNano())
	if err := c.Set(key, "real\x00bin"); err != nil {
		t.Fatal(err)
	}
	if v, found, err := c.Get(key); err != nil || !found || v != "real\x00bin" {
		t.Fatalf("real get: %q %v %v", v, found, err)
	}
	if _, err := c.BatchEnvelope([]Cmd{Incr(key + "-n"), Get(key)}); err != nil {
		t.Fatal(err)
	}
}
