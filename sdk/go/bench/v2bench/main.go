// Command v2bench compares, in one run against one server:
// raw v1 (hand-written line client), raw v2 (hand-written frames),
// SDK v2, SDK v1-fallback mode, and SDK MuxClient (concurrent).
// Workloads: sequential GET/SET/INCR, pipeline 10/100, concurrent
// 50, mixed cycle. Reports ops/s, p50/p99, errors, RSS, CPU.
//
// Usage: start a server (real beat-zig v2, or bench/mockserver),
// then: go run ./bench/v2bench -addr 127.0.0.1:16555 -reps 3
package main

import (
	"bufio"
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

var (
	addr  = flag.String("addr", "127.0.0.1:16555", "server address")
	reps  = flag.Int("reps", 3, "repetitions (median reported)")
	ops   = flag.Int("ops", 20000, "ops per sequential/pipeline workload")
	conc  = flag.Int("conc", 50, "concurrent clients/goroutines")
	value = flag.String("value", "0123456789abcdef", "value payload")
)

type result struct {
	name   string
	opsPer float64
	p50    time.Duration
	p99    time.Duration
	errs   int
	rssMB  float64
	cpuPct float64
}

func rssMB() float64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, _ := strconv.ParseFloat(f[1], 64)
				return kb / 1024
			}
		}
	}
	return 0
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func summarize(name string, totalOps int, durs []time.Duration, wall time.Duration, errs int, cpu0 time.Duration) result {
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	p := func(q float64) time.Duration {
		if len(durs) == 0 {
			return 0
		}
		i := int(q * float64(len(durs)))
		if i >= len(durs) {
			i = len(durs) - 1
		}
		return durs[i]
	}
	return result{name: name, opsPer: float64(totalOps) / wall.Seconds(),
		p50: p(0.50), p99: p(0.99), errs: errs, rssMB: rssMB(),
		cpuPct: 100 * float64(cpuTime()-cpu0) / float64(wall)}
}

// ---- raw v1 client: competent hand-written, prebuilt lines ----
type rawV1 struct {
	conn net.Conn
	r    *bufio.Reader
}

func dialRawV1() (*rawV1, error) {
	conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.(*net.TCPConn).SetNoDelay(true)
	return &rawV1{conn, bufio.NewReaderSize(conn, 8192)}, nil
}

func (c *rawV1) do(line []byte) error {
	if _, err := c.conn.Write(line); err != nil {
		return err
	}
	_, err := c.r.ReadSlice('\n')
	return err
}

func (c *rawV1) pipeline(line []byte, n int) error {
	buf := make([]byte, 0, len(line)*n)
	for i := 0; i < n; i++ {
		buf = append(buf, line...)
	}
	if _, err := c.conn.Write(buf); err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		if _, err := c.r.ReadSlice('\n'); err != nil {
			return err
		}
	}
	return nil
}

// ---- raw v2 client: hand-written frames, minimal parse ----
type rawV2 struct {
	conn net.Conn
	buf  []byte
	lo   int
	hi   int
}

func frame(op byte, key, args []byte) []byte {
	out := []byte{op, 0, byte(len(key)), byte(len(key) >> 8)}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(key)+len(args)))
	out = append(out, key...)
	return append(out, args...)
}

func dialRawV2() (*rawV2, error) {
	conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.(*net.TCPConn).SetNoDelay(true)
	c := &rawV2{conn: conn, buf: make([]byte, 65536)}
	// HELLO: proto 2..2, features all, caps, client_id.
	body := binary.LittleEndian.AppendUint16(nil, 2)
	body = binary.LittleEndian.AppendUint16(body, 2)
	body = binary.LittleEndian.AppendUint32(body, 0x3FF)
	body = binary.LittleEndian.AppendUint32(body, 0)
	body = binary.LittleEndian.AppendUint32(body, 16<<20)
	body = binary.LittleEndian.AppendUint32(body, 1<<20)
	body = binary.LittleEndian.AppendUint32(body, 256<<10)
	body = append(body, make([]byte, 16)...)
	hello := []byte{0, 0, 0, 0}
	hello = binary.LittleEndian.AppendUint32(hello, uint32(len(body)))
	hello = append(hello, body...)
	if _, err := conn.Write(hello); err != nil {
		return nil, err
	}
	if err := c.readReply(); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *rawV2) readReply() error {
	for {
		if c.hi-c.lo >= 8 {
			bodyLen := int(binary.LittleEndian.Uint32(c.buf[c.lo+4:]))
			total := 8 + bodyLen
			if c.buf[c.lo+1]&0x02 != 0 {
				total += 4
			}
			if c.hi-c.lo >= total {
				c.lo += total
				if c.lo == c.hi {
					c.lo, c.hi = 0, 0
				}
				return nil
			}
		}
		if c.lo > 0 {
			c.hi = copy(c.buf, c.buf[c.lo:c.hi])
			c.lo = 0
		}
		n, err := c.conn.Read(c.buf[c.hi:])
		if err != nil {
			return err
		}
		c.hi += n
	}
}

func (c *rawV2) do(f []byte) error {
	if _, err := c.conn.Write(f); err != nil {
		return err
	}
	return c.readReply()
}

func (c *rawV2) pipeline(f []byte, n int) error {
	buf := make([]byte, 0, len(f)*n)
	for i := 0; i < n; i++ {
		buf = append(buf, f...)
	}
	if _, err := c.conn.Write(buf); err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		if err := c.readReply(); err != nil {
			return err
		}
	}
	return nil
}

// ---- workloads ----

type client interface {
	get() error
	set() error
	incr() error
	pipelineGet(n int) error
	mixed() error // one cycle of 5 ops
	close()
}

type rawV1Client struct{ c *rawV1 }

func (r rawV1Client) get() error  { return r.c.do([]byte("GET benchkey\n")) }
func (r rawV1Client) set() error  { return r.c.do([]byte("SET benchkey " + *value + "\n")) }
func (r rawV1Client) incr() error { return r.c.do([]byte("INCR benchctr\n")) }
func (r rawV1Client) pipelineGet(n int) error {
	return r.c.pipeline([]byte("GET benchkey\n"), n)
}
func (r rawV1Client) mixed() error {
	for _, line := range []string{
		"SET benchkey " + *value + "\n", "GET benchkey\n", "INCR benchctr\n",
		"ADDSET benchset m1\n", "HASSET benchset m1\n",
	} {
		if err := r.c.do([]byte(line)); err != nil {
			return err
		}
	}
	return nil
}
func (r rawV1Client) close() { _ = r.c.conn.Close() }

type rawV2Client struct{ c *rawV2 }

func (r rawV2Client) get() error  { return r.c.do(frame(0x02, []byte("benchkey"), nil)) }
func (r rawV2Client) set() error  { return r.c.do(frame(0x03, []byte("benchkey"), []byte(*value))) }
func (r rawV2Client) incr() error { return r.c.do(frame(0x05, []byte("benchctr"), nil)) }
func (r rawV2Client) pipelineGet(n int) error {
	return r.c.pipeline(frame(0x02, []byte("benchkey"), nil), n)
}
func (r rawV2Client) mixed() error {
	member := binary.LittleEndian.AppendUint16(nil, 2)
	member = append(member, "m1"...)
	for _, f := range [][]byte{
		frame(0x03, []byte("benchkey"), []byte(*value)),
		frame(0x02, []byte("benchkey"), nil),
		frame(0x05, []byte("benchctr"), nil),
		frame(0x09, []byte("benchset"), member),
		frame(0x0B, []byte("benchset"), member),
	} {
		if err := r.c.do(f); err != nil {
			return err
		}
	}
	return nil
}
func (r rawV2Client) close() { _ = r.c.conn.Close() }

type sdkClient struct {
	c     *beat.Client
	cmds  []beat.Cmd
	res   []beat.Result
	batch *beat.Batch
}

func newSDKClient(proto beat.Protocol) (*sdkClient, error) {
	c, err := beat.ConnectOptions(*addr, beat.Options{Timeout: 10 * time.Second, Protocol: proto})
	if err != nil {
		return nil, err
	}
	return &sdkClient{c: c, batch: beat.NewBatch(100)}, nil
}

func (s *sdkClient) get() error {
	_, _, err := s.c.Get("benchkey")
	return err
}
func (s *sdkClient) set() error { return s.c.Set("benchkey", *value) }
func (s *sdkClient) incr() error {
	_, err := s.c.Incr("benchctr")
	return err
}
func (s *sdkClient) pipelineGet(n int) error {
	if len(s.cmds) != n {
		s.cmds = make([]beat.Cmd, n)
		for i := range s.cmds {
			s.cmds[i] = beat.Get("benchkey")
		}
		s.res = make([]beat.Result, n)
	}
	_, err := s.c.PipelineInto(s.cmds, s.res)
	return err
}
func (s *sdkClient) mixed() error {
	if err := s.c.Set("benchkey", *value); err != nil {
		return err
	}
	if _, _, err := s.c.Get("benchkey"); err != nil {
		return err
	}
	if _, err := s.c.Incr("benchctr"); err != nil {
		return err
	}
	if err := s.c.AddSet("benchset", "m1"); err != nil {
		return err
	}
	_, err := s.c.HasSet("benchset", "m1")
	return err
}
func (s *sdkClient) close() { _ = s.c.Close() }

func benchSeq(name string, mk func() (client, error), op func(client) error, totalOps int) result {
	var best *result
	for rep := 0; rep < *reps; rep++ {
		cl, err := mk()
		if err != nil {
			fmt.Println(name, "connect error:", err)
			return result{name: name}
		}
		// warmup
		for i := 0; i < 200; i++ {
			_ = op(cl)
		}
		durs := make([]time.Duration, 0, totalOps)
		errs := 0
		cpu0 := cpuTime()
		start := time.Now()
		for i := 0; i < totalOps; i++ {
			t0 := time.Now()
			if err := op(cl); err != nil {
				errs++
			}
			durs = append(durs, time.Since(t0))
		}
		wall := time.Since(start)
		cl.close()
		r := summarize(name, totalOps, durs, wall, errs, cpu0)
		if best == nil || r.opsPer > best.opsPer {
			rr := r
			best = &rr
		}
	}
	return *best
}

func benchPipeline(name string, mk func() (client, error), n int) result {
	rounds := *ops / n
	return benchSeq(name, mk, func(cl client) error {
		return cl.pipelineGet(n)
	}, rounds)
}

func benchConcurrent(name string, mk func() (client, error)) result {
	per := *ops / *conc
	var best *result
	for rep := 0; rep < *reps; rep++ {
		clients := make([]client, *conc)
		for i := range clients {
			cl, err := mk()
			if err != nil {
				fmt.Println(name, "connect error:", err)
				return result{name: name}
			}
			clients[i] = cl
		}
		durs := make([][]time.Duration, *conc)
		errs := make([]int, *conc)
		var wg sync.WaitGroup
		cpu0 := cpuTime()
		start := time.Now()
		for g := 0; g < *conc; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				durs[g] = make([]time.Duration, 0, per)
				for i := 0; i < per; i++ {
					t0 := time.Now()
					if err := clients[g].get(); err != nil {
						errs[g]++
					}
					durs[g] = append(durs[g], time.Since(t0))
				}
			}(g)
		}
		wg.Wait()
		wall := time.Since(start)
		for _, cl := range clients {
			cl.close()
		}
		var all []time.Duration
		totalErrs := 0
		for g := range durs {
			all = append(all, durs[g]...)
			totalErrs += errs[g]
		}
		r := summarize(name, per**conc, all, wall, totalErrs, cpu0)
		if best == nil || r.opsPer > best.opsPer {
			rr := r
			best = &rr
		}
	}
	return *best
}

func benchMux() result {
	per := *ops / *conc
	var best *result
	for rep := 0; rep < *reps; rep++ {
		m, err := beat.DialMux(*addr, beat.MuxOptions{
			Options: beat.Options{Timeout: 10 * time.Second}})
		if err != nil {
			fmt.Println("sdk-mux connect error:", err)
			return result{name: "sdk-mux"}
		}
		durs := make([][]time.Duration, *conc)
		errs := make([]int, *conc)
		var wg sync.WaitGroup
		cpu0 := cpuTime()
		start := time.Now()
		for g := 0; g < *conc; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				durs[g] = make([]time.Duration, 0, per)
				for i := 0; i < per; i++ {
					t0 := time.Now()
					if _, _, err := m.Get("benchkey"); err != nil {
						errs[g]++
					}
					durs[g] = append(durs[g], time.Since(t0))
				}
			}(g)
		}
		wg.Wait()
		wall := time.Since(start)
		_ = m.Close()
		var all []time.Duration
		totalErrs := 0
		for g := range durs {
			all = append(all, durs[g]...)
			totalErrs += errs[g]
		}
		r := summarize("sdk-mux", per**conc, all, wall, totalErrs, cpu0)
		if best == nil || r.opsPer > best.opsPer {
			rr := r
			best = &rr
		}
	}
	return *best
}

func printResults(title string, rs []result) {
	fmt.Println(title)
	for _, r := range rs {
		fmt.Printf("  %-10s %10.0f ops/s  p50 %7s  p99 %7s  errs %d  rss %.0fMB  cpu %.0f%%\n",
			r.name, r.opsPer, r.p50.Round(time.Microsecond), r.p99.Round(time.Microsecond),
			r.errs, r.rssMB, r.cpuPct)
	}
}

func main() {
	flag.Parse()
	makers := []struct {
		name string
		mk   func() (client, error)
	}{
		{"raw-v1", func() (client, error) { c, err := dialRawV1(); return rawV1Client{c}, err }},
		{"raw-v2", func() (client, error) { c, err := dialRawV2(); return rawV2Client{c}, err }},
		{"sdk-v2", func() (client, error) { return newSDKClient(beat.ProtocolV2) }},
		{"sdk-v1", func() (client, error) { return newSDKClient(beat.ProtocolV1) }},
	}
	// Seed key.
	if cl, err := makers[2].mk(); err == nil {
		_ = cl.set()
		cl.close()
	} else {
		fmt.Println("seed failed (is server up?):", err)
		os.Exit(1)
	}
	fmt.Printf("bench addr=%s ops=%d reps=%d conc=%d value=%dB (best of reps, same run)\n",
		*addr, *ops, *reps, *conc, len(*value))

	for _, w := range []struct {
		title string
		op    func(client) error
		total int
	}{
		{"sequential GET", func(c client) error { return c.get() }, *ops},
		{"sequential SET", func(c client) error { return c.set() }, *ops},
		{"sequential INCR", func(c client) error { return c.incr() }, *ops},
		{"mixed cycle x5 (ops = cycles)", func(c client) error { return c.mixed() }, *ops / 5},
	} {
		var rs []result
		for _, m := range makers {
			rs = append(rs, benchSeq(m.name, m.mk, w.op, w.total))
		}
		printResults(w.title, rs)
	}
	for _, n := range []int{10, 100} {
		var rs []result
		for _, m := range makers {
			r := benchPipeline(m.name, m.mk, n)
			r.opsPer *= float64(n) // rounds -> ops
			rs = append(rs, r)
		}
		printResults(fmt.Sprintf("pipeline %d GET (p50/p99 per batch)", n), rs)
	}
	var rs []result
	for _, m := range makers {
		rs = append(rs, benchConcurrent(m.name, m.mk))
	}
	rs = append(rs, benchMux())
	printResults(fmt.Sprintf("concurrent %d GET (mux = 1 conn)", *conc), rs)
}
