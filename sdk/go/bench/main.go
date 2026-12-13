// Command bench compares a hand-written raw Go client (net.Conn +
// bufio, manual protocol parse, no SDK) against the sdk/go client,
// same server, same workloads, alternating order per repetition.
//
// Usage: start the server, then
//
//	go run ./bench -addr 127.0.0.1:5555 -reps 5 -ops 20000
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

// ---------- raw client: competent hand-written, no SDK ----------

type rawClient struct {
	conn net.Conn
	r    *bufio.Reader
	buf  []byte
}

func rawConnect(addr string) (*rawClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	return &rawClient{conn: conn, r: bufio.NewReaderSize(conn, 8192)}, nil
}

func (c *rawClient) close() { _ = c.conn.Close() }

// do writes one prebuilt line and reads/parses the one-line reply.
func (c *rawClient) do(line []byte) error {
	if _, err := c.conn.Write(line); err != nil {
		return err
	}
	return c.readReply()
}

func (c *rawClient) readReply() error {
	b, err := c.r.ReadSlice('\n')
	if err != nil {
		return err
	}
	if len(b) > 0 && b[0] == '-' {
		return fmt.Errorf("server error: %s", strings.TrimSpace(string(b)))
	}
	return nil
}

// pipeline writes all lines in one write, reads replies in order.
func (c *rawClient) pipeline(lines []string) error {
	c.buf = c.buf[:0]
	for _, l := range lines {
		c.buf = append(c.buf, l...)
	}
	if _, err := c.conn.Write(c.buf); err != nil {
		return err
	}
	for range lines {
		if err := c.readReply(); err != nil {
			return err
		}
	}
	return nil
}

// ---------- workload abstraction ----------

// clientIface is the subset both implementations expose to workloads.
// idx is the operation index (for distinct-key workloads).
type clientIface interface {
	ping() error
	getHit() error
	getMiss() error
	set() error
	del(idx int) error
	incrSame() error
	incrDistinct(idx int) error
	addSet() error
	hasSet() error
	mixed(idx int) error
	pipelineMixed(depth int) error
	close()
}

type rawWrap struct{ c *rawClient }

var (
	linePing    = []byte("PING\n")
	lineGetHit  = []byte("GET benchkey\n")
	lineGetMiss = []byte("GET benchmiss\n")
	lineSet     = []byte("SET benchkey benchvalue\n")
	lineIncr    = []byte("INCR benchcounter\n")
	lineAddSet  = []byte("ADDSET benchset member1\n")
	lineHasSet  = []byte("HASSET benchset member1\n")
)

// doKey builds "<prefix><i>\n" in the reused buffer.
func (c *rawClient) doKey(prefix string, i int) error {
	c.buf = append(c.buf[:0], prefix...)
	c.buf = strconv.AppendInt(c.buf, int64(i), 10)
	c.buf = append(c.buf, '\n')
	if _, err := c.conn.Write(c.buf); err != nil {
		return err
	}
	return c.readReply()
}

func (w rawWrap) ping() error    { return w.c.do(linePing) }
func (w rawWrap) getHit() error  { return w.c.do(lineGetHit) }
func (w rawWrap) getMiss() error { return w.c.do(lineGetMiss) }
func (w rawWrap) set() error     { return w.c.do(lineSet) }
func (w rawWrap) del(i int) error {
	return w.c.doKey("DEL delkey", i)
}
func (w rawWrap) incrSame() error { return w.c.do(lineIncr) }
func (w rawWrap) incrDistinct(i int) error {
	return w.c.doKey("INCR inckey", i)
}
func (w rawWrap) addSet() error { return w.c.do(lineAddSet) }
func (w rawWrap) hasSet() error { return w.c.do(lineHasSet) }
func (w rawWrap) mixed(i int) error {
	switch i % 5 {
	case 0:
		return w.ping()
	case 1:
		return w.getHit()
	case 2:
		return w.set()
	case 3:
		return w.incrSame()
	default:
		return w.hasSet()
	}
}

var mixedLines = []string{
	"PING\n", "GET benchkey\n", "SET benchkey benchvalue\n",
	"INCR benchcounter\n", "HASSET benchset member1\n",
}

func (w rawWrap) pipelineMixed(depth int) error {
	lines := make([]string, depth)
	for i := range lines {
		lines[i] = mixedLines[i%len(mixedLines)]
	}
	return w.c.pipeline(lines)
}
func (w rawWrap) close() { w.c.close() }

type sdkWrap struct {
	c       *beat.Client
	cmds    []beat.Cmd
	results []beat.Result
	buf     []byte
	keyBuf  []byte
}

func (w *sdkWrap) ping() error { return w.c.Ping() }
func (w *sdkWrap) getHit() error {
	var err error
	w.buf, _, err = w.c.GetBytes("benchkey", w.buf[:0])
	return err
}
func (w *sdkWrap) getMiss() error { _, _, err := w.c.Get("benchmiss"); return err }
func (w *sdkWrap) set() error     { return w.c.Set("benchkey", "benchvalue") }
func (w *sdkWrap) del(i int) error {
	w.keyBuf = strconv.AppendInt(append(w.keyBuf[:0], "delkey"...), int64(i), 10)
	_, err := w.c.DelBytes(w.keyBuf)
	return err
}
func (w *sdkWrap) incrSame() error { _, err := w.c.Incr("benchcounter"); return err }
func (w *sdkWrap) incrDistinct(i int) error {
	w.keyBuf = strconv.AppendInt(append(w.keyBuf[:0], "inckey"...), int64(i), 10)
	_, err := w.c.IncrBytes(w.keyBuf)
	return err
}
func (w *sdkWrap) addSet() error { return w.c.AddSet("benchset", "member1") }
func (w *sdkWrap) hasSet() error { _, err := w.c.HasSet("benchset", "member1"); return err }
func (w *sdkWrap) mixed(i int) error {
	switch i % 5 {
	case 0:
		return w.ping()
	case 1:
		return w.getHit()
	case 2:
		return w.set()
	case 3:
		return w.incrSame()
	default:
		return w.hasSet()
	}
}

var mixedCmds = []beat.Cmd{
	beat.Ping(), beat.Get("benchkey"), beat.Set("benchkey", "benchvalue"),
	beat.Incr("benchcounter"), beat.HasSet("benchset", "member1"),
}

func (w *sdkWrap) pipelineMixed(depth int) error {
	if cap(w.cmds) < depth {
		w.cmds = make([]beat.Cmd, depth)
		w.results = make([]beat.Result, depth)
	}
	cmds := w.cmds[:depth]
	for i := range cmds {
		cmds[i] = mixedCmds[i%len(mixedCmds)]
	}
	var err error
	w.results, err = w.c.PipelineInto(cmds, w.results)
	return err
}
func (w *sdkWrap) close() { _ = w.c.Close() }

// ---------- measurement ----------

type result struct {
	opsPerSec float64
	p50, p99  time.Duration
	allocsOp  float64
	bytesOp   float64
	cpuPct    float64 // client process CPU, 100% = one core
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// runSingle runs ops operations on one connection, timing each op
// (for pipeline workloads one "op" is one command in the batch).
func runSingle(c clientIface, ops int, fn func(c clientIface, i int) error) (result, error) {
	lat := make([]time.Duration, 0, ops)
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	cpu0 := cpuTime()
	start := time.Now()
	for i := 0; i < ops; i++ {
		t0 := time.Now()
		if err := fn(c, i); err != nil {
			return result{}, err
		}
		lat = append(lat, time.Since(t0))
	}
	elapsed := time.Since(start)
	cpu := cpuTime() - cpu0
	runtime.ReadMemStats(&m1)
	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	return result{
		opsPerSec: float64(ops) / elapsed.Seconds(),
		p50:       lat[len(lat)/2],
		p99:       lat[int(float64(len(lat))*0.99)],
		allocsOp:  float64(m1.Mallocs-m0.Mallocs) / float64(ops),
		bytesOp:   float64(m1.TotalAlloc-m0.TotalAlloc) / float64(ops),
		cpuPct:    100 * float64(cpu) / float64(elapsed),
	}, nil
}

// runPipeline measures throughput at a pipeline depth; latency is
// per-batch divided by depth (amortized per command).
func runPipeline(c clientIface, depth, batches int) (result, error) {
	lat := make([]time.Duration, 0, batches)
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	cpu0 := cpuTime()
	start := time.Now()
	for i := 0; i < batches; i++ {
		t0 := time.Now()
		if err := c.pipelineMixed(depth); err != nil {
			return result{}, err
		}
		lat = append(lat, time.Since(t0)/time.Duration(depth))
	}
	elapsed := time.Since(start)
	cpu := cpuTime() - cpu0
	runtime.ReadMemStats(&m1)
	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	ops := depth * batches
	return result{
		opsPerSec: float64(ops) / elapsed.Seconds(),
		p50:       lat[len(lat)/2],
		p99:       lat[int(float64(len(lat))*0.99)],
		allocsOp:  float64(m1.Mallocs-m0.Mallocs) / float64(ops),
		bytesOp:   float64(m1.TotalAlloc-m0.TotalAlloc) / float64(ops),
		cpuPct:    100 * float64(cpu) / float64(elapsed),
	}, nil
}

// runConcurrent runs conns clients in parallel, opsPerConn mixed ops each.
func runConcurrent(addr string, sdk bool, conns, opsPerConn int) (result, error) {
	clients := make([]clientIface, conns)
	for i := range clients {
		c, err := connect(addr, sdk)
		if err != nil {
			return result{}, err
		}
		clients[i] = c
		defer c.close()
	}
	lat := make([][]time.Duration, conns)
	errs := make([]error, conns)
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	cpu0 := cpuTime()
	start := time.Now()
	var wg sync.WaitGroup
	for i := range clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			lat[i] = make([]time.Duration, 0, opsPerConn)
			for j := 0; j < opsPerConn; j++ {
				t0 := time.Now()
				if err := clients[i].mixed(j); err != nil {
					errs[i] = err
					return
				}
				lat[i] = append(lat[i], time.Since(t0))
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	cpu := cpuTime() - cpu0
	runtime.ReadMemStats(&m1)
	for _, err := range errs {
		if err != nil {
			return result{}, err
		}
	}
	all := make([]time.Duration, 0, conns*opsPerConn)
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Slice(all, func(a, b int) bool { return all[a] < all[b] })
	ops := conns * opsPerConn
	return result{
		opsPerSec: float64(ops) / elapsed.Seconds(),
		p50:       all[len(all)/2],
		p99:       all[int(float64(len(all))*0.99)],
		allocsOp:  float64(m1.Mallocs-m0.Mallocs) / float64(ops),
		bytesOp:   float64(m1.TotalAlloc-m0.TotalAlloc) / float64(ops),
		cpuPct:    100 * float64(cpu) / float64(elapsed),
	}, nil
}

func connect(addr string, sdk bool) (clientIface, error) {
	if sdk {
		// 60s: raw has no per-op deadline; a tight SDK timeout
		// turns load-induced queueing at 30k+ conns into deadline
		// errors raw never reports. Override BEAT_TIMEOUT_SEC.
		timeout := 60 * time.Second
		if v := os.Getenv("BEAT_TIMEOUT_SEC"); v != "" {
			if n, err := strconv.Atoi(v); err == nil {
				timeout = time.Duration(n) * time.Second
			}
		}
		opts := beat.Options{Timeout: timeout}
		if v := os.Getenv("BEAT_BUSYPOLL"); v != "" {
			opts.BusyPollMicros, _ = strconv.Atoi(v)
		}
		if os.Getenv("BEAT_NOFASTPATH") != "" {
			opts.NoFastPath = true
		}
		if os.Getenv("BEAT_FORCEFASTPATH") != "" {
			opts.ForceFastPath = true
		}
		c, err := beat.ConnectOptions(addr, opts)
		if err != nil {
			return nil, err
		}
		return &sdkWrap{c: c, buf: make([]byte, 0, 256)}, nil
	}
	c, err := rawConnect(addr)
	if err != nil {
		return nil, err
	}
	return rawWrap{c}, nil
}

// seed prepares benchkey/benchset and delkey0..n-1 (untimed).
func seed(addr string, delKeys int) error {
	c, err := beat.Connect(addr, 10*time.Second)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := c.Set("benchkey", "benchvalue"); err != nil {
		return err
	}
	if err := c.AddSet("benchset", "member1"); err != nil {
		return err
	}
	for base := 0; base < delKeys; base += 100 {
		cmds := make([]beat.Cmd, 0, 100)
		for i := base; i < base+100 && i < delKeys; i++ {
			cmds = append(cmds, beat.Set("delkey"+strconv.Itoa(i), "v"))
		}
		if _, err := c.Pipeline(cmds); err != nil {
			return err
		}
	}
	return nil
}

func median(rs []result, pick func(result) float64) float64 {
	vals := make([]float64, len(rs))
	for i, r := range rs {
		vals[i] = pick(r)
	}
	sort.Float64s(vals)
	return vals[len(vals)/2]
}

// ---------- full six-test ramp (raw vs SDK, Erlang-vs-Zig style) ----------
//
// For each connection level: connect all clients, verify each with a
// PING (held count), then every connection runs mixed ops in parallel.
// Reports held/errors (scalability+concurrency), ops/s (load),
// p50/p99 (performance), client+server CPU% (CPU), client RSS and
// allocs/op (memory). Server CPU needs -server-pid (Linux /proc).

type rampResult struct {
	held, connErrs, opErrs int
	opsPerSec              float64
	p50, p99               time.Duration
	clientCPU, serverCPU   float64
	rssMB, bytesPerConn    float64
	allocsOp, bytesOp      float64
	ops                    int
	elapsedSec             float64
	clientCPUSec           float64
	serverCPUSec           float64
	latBuckets             [latBucketCount]int64
}

func rssBytes() int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			f := strings.Fields(line)
			if len(f) >= 2 {
				kb, _ := strconv.ParseInt(f[1], 10, 64)
				return kb * 1024
			}
		}
	}
	return 0
}

// procCPU returns utime+stime of pid (USER_HZ=100 on Linux x86_64).
func procCPU(pid int) time.Duration {
	if pid <= 0 {
		return 0
	}
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0
	}
	s := string(b)
	i := strings.LastIndex(s, ")")
	if i < 0 {
		return 0
	}
	f := strings.Fields(s[i+1:])
	if len(f) < 13 {
		return 0
	}
	ut, _ := strconv.ParseInt(f[11], 10, 64) // field 14 overall
	st, _ := strconv.ParseInt(f[12], 10, 64) // field 15 overall
	return time.Duration(ut+st) * 10 * time.Millisecond
}

// latBuckets is a log2-microsecond latency histogram (bucket i
// covers [2^i, 2^(i+1)) us) so shard processes can report mergeable
// percentiles without shipping every sample.
const latBucketCount = 28

func latBucket(d time.Duration) int {
	us := uint64(d.Microseconds())
	b := 0
	for us > 1 && b < latBucketCount-1 {
		us >>= 1
		b++
	}
	return b
}

// connectAll dials conns clients in parallel (128 workers) across
// addrs round-robin — spreading destination IPs spreads ephemeral
// ports (one dst ip:port caps at ~28k tuples with the default
// Linux port range) — and verifies each with a PING.
func connectAll(addrs []string, sdk bool, conns int) ([]clientIface, int) {
	clients := make([]clientIface, conns)
	var connErrs int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, 128)
	for i := 0; i < conns; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			c, err := connect(addrs[i%len(addrs)], sdk)
			if err == nil {
				err = c.ping()
			}
			if err != nil {
				if c != nil {
					c.close()
				}
				mu.Lock()
				connErrs++
				mu.Unlock()
				return
			}
			clients[i] = c
		}(i)
	}
	wg.Wait()
	held := clients[:0]
	for _, c := range clients {
		if c != nil {
			held = append(held, c)
		}
	}
	return held, int(connErrs)
}

func closeAll(clients []clientIface) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, 256)
	for _, c := range clients {
		wg.Add(1)
		sem <- struct{}{}
		go func(c clientIface) {
			defer wg.Done()
			defer func() { <-sem }()
			c.close()
		}(c)
	}
	wg.Wait()
}

// runRampHeld runs opsPerConn mixed ops on every held client in
// parallel and fills the measurement fields of r.
func runRampHeld(clients []clientIface, opsPerConn int, serverPids []int, r *rampResult) {
	held := len(clients)
	lat := make([][]time.Duration, held)
	opErrs := make([]int, held)
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	cpu0 := cpuTime()
	srv0 := make([]time.Duration, len(serverPids))
	for i, pid := range serverPids {
		srv0[i] = procCPU(pid)
	}
	start := time.Now()
	var wg sync.WaitGroup
	for i := range clients {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			lat[i] = make([]time.Duration, 0, opsPerConn)
			for j := 0; j < opsPerConn; j++ {
				t0 := time.Now()
				if err := clients[i].mixed(j); err != nil {
					opErrs[i]++
					continue
				}
				lat[i] = append(lat[i], time.Since(t0))
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	cpu := cpuTime() - cpu0
	var srv time.Duration
	for i, pid := range serverPids {
		srv += procCPU(pid) - srv0[i]
	}
	runtime.ReadMemStats(&m1)
	all := make([]time.Duration, 0, held*opsPerConn)
	errs := 0
	for i, l := range lat {
		all = append(all, l...)
		errs += opErrs[i]
		for _, d := range l {
			r.latBuckets[latBucket(d)]++
		}
	}
	sort.Slice(all, func(a, b int) bool { return all[a] < all[b] })
	r.opErrs = errs
	r.elapsedSec = elapsed.Seconds()
	r.ops = len(all)
	if len(all) > 0 {
		r.opsPerSec = float64(len(all)) / elapsed.Seconds()
		r.p50 = all[len(all)/2]
		r.p99 = all[int(float64(len(all))*0.99)]
		r.allocsOp = float64(m1.Mallocs-m0.Mallocs) / float64(len(all))
		r.bytesOp = float64(m1.TotalAlloc-m0.TotalAlloc) / float64(len(all))
	}
	r.clientCPU = 100 * float64(cpu) / float64(elapsed)
	r.clientCPUSec = cpu.Seconds()
	if len(serverPids) > 0 {
		r.serverCPU = 100 * float64(srv) / float64(elapsed)
		r.serverCPUSec = srv.Seconds()
	}
}

func runRamp(addrs []string, sdk bool, conns, totalOps int, serverPids []int) rampResult {
	debug.FreeOSMemory()
	rss0 := rssBytes()
	clients, connErrs := connectAll(addrs, sdk, conns)
	held := len(clients)
	runtime.GC()
	rssHeld := rssBytes()
	opsPerConn := totalOps / max(held, 1)
	if opsPerConn < 20 {
		opsPerConn = 20
	}
	r := rampResult{held: held, connErrs: connErrs, rssMB: float64(rssHeld) / 1e6}
	if held > 0 {
		r.bytesPerConn = float64(rssHeld-rss0) / float64(held)
	}
	runRampHeld(clients, opsPerConn, serverPids, &r)
	closeAll(clients)
	return r
}

func runFull(addrs []string, reps int, levels []int, totalOps int, serverPids []int) {
	fmt.Printf("Full ramp: mixed ops, ~%d ops/level/run (min 20/conn), %d reps alternating, median. Client fd limit caps levels (see docs).\n\n", totalOps, reps)
	fmt.Printf("| Conns | Side | Held | Errors (conn+op) | Ops/s | p50 | p99 | Client CPU%% | Server CPU%% | Client RSS MB | Client B/conn | Allocs/op (B/op) |\n")
	fmt.Printf("|---:|---|---:|---:|---:|---|---|---:|---:|---:|---:|---|\n")
	for _, conns := range levels {
		var rawRes, sdkRes []rampResult
		for rep := 0; rep < reps; rep++ {
			order := []bool{false, true}
			if rep%2 == 1 {
				order = []bool{true, false}
			}
			for _, sdk := range order {
				r := runRamp(addrs, sdk, conns, totalOps, serverPids)
				if sdk {
					sdkRes = append(sdkRes, r)
				} else {
					rawRes = append(rawRes, r)
				}
				time.Sleep(300 * time.Millisecond) // let sockets drain
			}
		}
		for _, side := range []struct {
			name string
			res  []rampResult
		}{{"raw Go", rawRes}, {"SDK Go", sdkRes}} {
			rs := side.res
			pick := func(f func(rampResult) float64) float64 {
				vals := make([]float64, len(rs))
				for i, r := range rs {
					vals[i] = f(r)
				}
				sort.Float64s(vals)
				return vals[len(vals)/2]
			}
			fmt.Printf("| %d | %s | %.0f | %.0f | %.0f | %v | %v | %.0f | %.0f | %.1f | %.0f | %.2f (%.0f) |\n",
				conns, side.name,
				pick(func(r rampResult) float64 { return float64(r.held) }),
				pick(func(r rampResult) float64 { return float64(r.connErrs + r.opErrs) }),
				pick(func(r rampResult) float64 { return r.opsPerSec }),
				time.Duration(pick(func(r rampResult) float64 { return float64(r.p50) })).Round(time.Microsecond),
				time.Duration(pick(func(r rampResult) float64 { return float64(r.p99) })).Round(time.Microsecond),
				pick(func(r rampResult) float64 { return r.clientCPU }),
				pick(func(r rampResult) float64 { return r.serverCPU }),
				pick(func(r rampResult) float64 { return r.rssMB }),
				pick(func(r rampResult) float64 { return r.bytesPerConn }),
				pick(func(r rampResult) float64 { return r.allocsOp }),
				pick(func(r rampResult) float64 { return r.bytesOp }),
			)
		}
	}
}

// rampShardJSON is one shard process's report for bench/ramp.py,
// which shards clients (and, when the fd limit forces it, servers
// via SO_REUSEPORT) to reach connection counts a single process
// cannot hold under RLIMIT_NOFILE.
type rampShardJSON struct {
	Side         string  `json:"side"`
	Conns        int     `json:"conns"`
	Held         int     `json:"held"`
	ConnErrs     int     `json:"conn_errs"`
	OpErrs       int     `json:"op_errs"`
	Ops          int     `json:"ops"`
	ElapsedSec   float64 `json:"elapsed_sec"`
	OpsPerSec    float64 `json:"ops_per_sec"`
	P50Us        int64   `json:"p50_us"`
	P99Us        int64   `json:"p99_us"`
	LatBuckets   []int64 `json:"lat_buckets"`
	ClientCPUPct float64 `json:"client_cpu_pct"`
	ClientCPUSec float64 `json:"client_cpu_sec"`
	RSSMB        float64 `json:"rss_mb"`
	BytesPerConn float64 `json:"bytes_per_conn"`
	AllocsOp     float64 `json:"allocs_op"`
	BytesOp      float64 `json:"bytes_op"`
	FastPathLive int     `json:"fast_path_live"`
}

// runRampOne is one client shard: connect+hold, signal readyFile,
// wait for goFile (barrier so all shards start together), run
// opsPerConn mixed ops per conn, print one JSON line, close.
func runRampOne(addrs []string, sdk bool, conns, opsPerConn int, readyFile, goFile string) {
	debug.FreeOSMemory()
	rss0 := rssBytes()
	clients, connErrs := connectAll(addrs, sdk, conns)
	held := len(clients)
	runtime.GC()
	rssHeld := rssBytes()
	if readyFile != "" {
		_ = os.WriteFile(readyFile, []byte(strconv.Itoa(held)), 0o644)
	}
	if goFile != "" {
		deadline := time.Now().Add(15 * time.Minute)
		for {
			if _, err := os.Stat(goFile); err == nil {
				break
			}
			if time.Now().After(deadline) {
				fmt.Fprintln(os.Stderr, "ramp-one: go file timeout")
				os.Exit(1)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	r := rampResult{held: held, connErrs: connErrs, rssMB: float64(rssHeld) / 1e6}
	if held > 0 {
		r.bytesPerConn = float64(rssHeld-rss0) / float64(held)
	}
	runRampHeld(clients, opsPerConn, nil, &r)
	side := "raw"
	fastLive := 0
	if sdk {
		side = "sdk"
		fastLive = beat.FastPathLive()
	}
	out := rampShardJSON{
		Side: side, Conns: conns, Held: held, ConnErrs: connErrs,
		OpErrs: r.opErrs, Ops: r.ops, ElapsedSec: r.elapsedSec,
		OpsPerSec: r.opsPerSec, P50Us: r.p50.Microseconds(),
		P99Us: r.p99.Microseconds(), LatBuckets: r.latBuckets[:],
		ClientCPUPct: r.clientCPU, ClientCPUSec: r.clientCPUSec,
		RSSMB: r.rssMB, BytesPerConn: r.bytesPerConn,
		AllocsOp: r.allocsOp, BytesOp: r.bytesOp, FastPathLive: fastLive,
	}
	enc, _ := json.Marshal(out)
	fmt.Println(string(enc))
	closeAll(clients)
}

// runPaired interleaves raw and SDK bursts of the same workload so
// machine-load drift hits both sides equally (the dev VM is shared;
// sequential reps swing more than the client difference). Reports
// total-time ops/s per side and SDK overhead %.
func runPaired(addr string, rounds, burst int) {
	type wl struct {
		name string
		fn   func(c clientIface, i int) error
	}
	workloads := []wl{
		{"PING", func(c clientIface, i int) error { return c.ping() }},
		{"GET hit", func(c clientIface, i int) error { return c.getHit() }},
		{"GET miss", func(c clientIface, i int) error { return c.getMiss() }},
		{"SET", func(c clientIface, i int) error { return c.set() }},
		{"INCR same key", func(c clientIface, i int) error { return c.incrSame() }},
		{"ADDSET", func(c clientIface, i int) error { return c.addSet() }},
		{"HASSET", func(c clientIface, i int) error { return c.hasSet() }},
		{"mixed", func(c clientIface, i int) error { return c.mixed(i) }},
		{"pipeline mixed depth 10", func(c clientIface, i int) error { return c.pipelineMixed(10) }},
		{"pipeline mixed depth 100", func(c clientIface, i int) error { return c.pipelineMixed(100) }},
	}
	fmt.Printf("Paired interleaved: %d rounds x %d ops/burst/side, alternating order.\n\n", rounds, burst)
	fmt.Printf("| Workload | Raw ops/s | SDK ops/s | SDK overhead |\n|---|---:|---:|---:|\n")
	for _, w := range workloads {
		raw, err := connect(addr, false)
		if err != nil {
			panic(err)
		}
		sdk, err := connect(addr, true)
		if err != nil {
			panic(err)
		}
		mult := 1
		if strings.HasPrefix(w.name, "pipeline") {
			fmt.Sscanf(w.name[strings.LastIndex(w.name, " ")+1:], "%d", &mult)
		}
		for _, c := range []clientIface{raw, sdk} {
			for i := 0; i < 200; i++ {
				if err := w.fn(c, i); err != nil {
					panic(err)
				}
			}
		}
		var rawDur, sdkDur time.Duration
		for r := 0; r < rounds; r++ {
			order := []struct {
				c   clientIface
				dur *time.Duration
			}{{raw, &rawDur}, {sdk, &sdkDur}}
			if r%2 == 1 {
				order[0], order[1] = order[1], order[0]
			}
			for _, side := range order {
				start := time.Now()
				for i := 0; i < burst; i++ {
					if err := w.fn(side.c, i); err != nil {
						panic(err)
					}
				}
				*side.dur += time.Since(start)
			}
		}
		ops := float64(rounds * burst * mult)
		rawOps := ops / rawDur.Seconds()
		sdkOps := ops / sdkDur.Seconds()
		fmt.Printf("| %s | %.0f | %.0f | %+.1f%% |\n", w.name, rawOps, sdkOps,
			100*(rawOps-sdkOps)/rawOps)
		raw.close()
		sdk.close()
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:5555", "server address")
	addrsFlag := flag.String("addrs", "", "comma-separated server addresses for ramp modes (round-robin; spreads ephemeral ports)")
	reps := flag.Int("reps", 5, "repetitions per workload (alternating order)")
	ops := flag.Int("ops", 20000, "operations per single-connection run")
	only := flag.String("only", "", "comma-separated workload names to run (default all)")
	paired := flag.Bool("paired", false, "paired interleaved raw/SDK bursts (load-drift resistant)")
	full := flag.Bool("full", false, "full six-test connection ramp instead of per-command workloads")
	levelsFlag := flag.String("levels", "100,500,1000,2000,3000", "comma-separated connection levels for -full")
	rampOps := flag.Int("ramp-ops", 60000, "target ops per ramp level/run (min 20/conn)")
	serverPid := flag.Int("server-pid", 0, "server PID for server CPU% in -full mode")
	serverPidsFlag := flag.String("server-pids", "", "comma-separated server PIDs for server CPU% in -full mode")
	rampOne := flag.Bool("ramp-one", false, "one client shard for bench/ramp.py: hold -conns, barrier on files, JSON report")
	side := flag.String("side", "sdk", "ramp-one side: sdk|raw")
	conns := flag.Int("conns", 100, "ramp-one connections to hold")
	opsPerConn := flag.Int("ops-per-conn", 20, "ramp-one mixed ops per connection")
	readyFile := flag.String("ready-file", "", "ramp-one: write held count here once connected")
	goFile := flag.String("go-file", "", "ramp-one: wait until this file exists before running ops")
	flag.Parse()
	if v := os.Getenv("BEAT_FASTPATH_BUDGET"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			beat.SetFastPathBudget(n)
		}
	}
	addrs := []string{*addr}
	if *addrsFlag != "" {
		addrs = strings.Split(*addrsFlag, ",")
	}
	if *rampOne {
		runRampOne(addrs, *side == "sdk", *conns, *opsPerConn, *readyFile, *goFile)
		return
	}
	if *paired {
		if err := seed(*addr, 0); err != nil {
			fmt.Fprintln(os.Stderr, "seed:", err)
			os.Exit(1)
		}
		runPaired(*addr, *reps, *ops)
		return
	}
	if *full {
		if err := seed(addrs[0], 0); err != nil {
			fmt.Fprintln(os.Stderr, "seed:", err)
			os.Exit(1)
		}
		var levels []int
		for _, f := range strings.Split(*levelsFlag, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(f))
			if err != nil || n <= 0 {
				fmt.Fprintln(os.Stderr, "bad -levels:", *levelsFlag)
				os.Exit(1)
			}
			levels = append(levels, n)
		}
		var pids []int
		if *serverPid > 0 {
			pids = append(pids, *serverPid)
		}
		if *serverPidsFlag != "" {
			for _, f := range strings.Split(*serverPidsFlag, ",") {
				if n, err := strconv.Atoi(strings.TrimSpace(f)); err == nil && n > 0 {
					pids = append(pids, n)
				}
			}
		}
		runFull(addrs, *reps, levels, *rampOps, pids)
		return
	}

	type workload struct {
		name string
		run  func(sdk bool) (result, error)
	}
	single := func(fn func(c clientIface, i int) error) func(bool) (result, error) {
		return func(sdk bool) (result, error) {
			c, err := connect(*addr, sdk)
			if err != nil {
				return result{}, err
			}
			defer c.close()
			// warmup
			for i := 0; i < 1000; i++ {
				if err := fn(c, i); err != nil {
					return result{}, err
				}
			}
			return runSingle(c, *ops, fn)
		}
	}
	workloads := []workload{
		{"PING", single(func(c clientIface, i int) error { return c.ping() })},
		{"GET hit", single(func(c clientIface, i int) error { return c.getHit() })},
		{"GET miss", single(func(c clientIface, i int) error { return c.getMiss() })},
		{"SET", single(func(c clientIface, i int) error { return c.set() })},
		{"DEL existing", func(sdk bool) (result, error) {
			if err := seed(*addr, *ops); err != nil {
				return result{}, err
			}
			c, err := connect(*addr, sdk)
			if err != nil {
				return result{}, err
			}
			defer c.close()
			return runSingle(c, *ops, func(c clientIface, i int) error { return c.del(i) })
		}},
		{"INCR same key", single(func(c clientIface, i int) error { return c.incrSame() })},
		{"INCR distinct keys", single(func(c clientIface, i int) error { return c.incrDistinct(i) })},
		{"ADDSET", single(func(c clientIface, i int) error { return c.addSet() })},
		{"HASSET", single(func(c clientIface, i int) error { return c.hasSet() })},
		{"mixed", single(func(c clientIface, i int) error { return c.mixed(i) })},
	}
	for _, depth := range []int{1, 10, 100} {
		depth := depth
		workloads = append(workloads, workload{
			fmt.Sprintf("pipeline mixed depth %d", depth),
			func(sdk bool) (result, error) {
				c, err := connect(*addr, sdk)
				if err != nil {
					return result{}, err
				}
				defer c.close()
				for i := 0; i < 100; i++ {
					if err := c.pipelineMixed(depth); err != nil {
						return result{}, err
					}
				}
				return runPipeline(c, depth, *ops/depth)
			},
		})
	}
	for _, conns := range []int{1, 10, 100} {
		conns := conns
		workloads = append(workloads, workload{
			fmt.Sprintf("mixed %d conns", conns),
			func(sdk bool) (result, error) {
				return runConcurrent(*addr, sdk, conns, *ops/conns)
			},
		})
	}

	if err := seed(*addr, 0); err != nil {
		fmt.Fprintln(os.Stderr, "seed:", err)
		os.Exit(1)
	}

	if *only != "" {
		want := map[string]bool{}
		for _, n := range strings.Split(*only, ",") {
			want[n] = true
		}
		filtered := workloads[:0]
		for _, wl := range workloads {
			if want[wl.name] {
				filtered = append(filtered, wl)
			}
		}
		workloads = filtered
	}
	fmt.Printf("| Workload | Raw ops/s | SDK ops/s | SDK overhead | Raw p50/p99 | SDK p50/p99 | Raw allocs/op (B/op) | SDK allocs/op (B/op) | Raw CPU%% | SDK CPU%% |\n")
	fmt.Printf("|---|---:|---:|---:|---|---|---|---|---:|---:|\n")
	for _, wl := range workloads {
		var rawRes, sdkRes []result
		for rep := 0; rep < *reps; rep++ {
			order := []bool{false, true}
			if rep%2 == 1 {
				order = []bool{true, false}
			}
			for _, sdk := range order {
				r, err := wl.run(sdk)
				if err != nil {
					fmt.Fprintf(os.Stderr, "%s sdk=%v: %v\n", wl.name, sdk, err)
					os.Exit(1)
				}
				if sdk {
					sdkRes = append(sdkRes, r)
				} else {
					rawRes = append(rawRes, r)
				}
			}
		}
		rawOps := median(rawRes, func(r result) float64 { return r.opsPerSec })
		sdkOps := median(sdkRes, func(r result) float64 { return r.opsPerSec })
		overhead := 100 * (rawOps - sdkOps) / rawOps
		fmt.Printf("| %s | %.0f | %.0f | %+.1f%% | %v/%v | %v/%v | %.1f (%.0f) | %.1f (%.0f) | %.0f | %.0f |\n",
			wl.name, rawOps, sdkOps, overhead,
			time.Duration(median(rawRes, func(r result) float64 { return float64(r.p50) })).Round(time.Microsecond),
			time.Duration(median(rawRes, func(r result) float64 { return float64(r.p99) })).Round(time.Microsecond),
			time.Duration(median(sdkRes, func(r result) float64 { return float64(r.p50) })).Round(time.Microsecond),
			time.Duration(median(sdkRes, func(r result) float64 { return float64(r.p99) })).Round(time.Microsecond),
			median(rawRes, func(r result) float64 { return r.allocsOp }),
			median(rawRes, func(r result) float64 { return r.bytesOp }),
			median(sdkRes, func(r result) float64 { return r.allocsOp }),
			median(sdkRes, func(r result) float64 { return r.bytesOp }),
			median(rawRes, func(r result) float64 { return r.cpuPct }),
			median(sdkRes, func(r result) float64 { return r.cpuPct }),
		)
	}
}
