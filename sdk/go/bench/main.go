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
	"flag"
	"fmt"
	"net"
	"os"
	"runtime"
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

type sdkWrap struct{ c *beat.Client }

func (w sdkWrap) ping() error    { return w.c.Ping() }
func (w sdkWrap) getHit() error  { _, _, err := w.c.Get("benchkey"); return err }
func (w sdkWrap) getMiss() error { _, _, err := w.c.Get("benchmiss"); return err }
func (w sdkWrap) set() error     { return w.c.Set("benchkey", "benchvalue") }
func (w sdkWrap) del(i int) error {
	_, err := w.c.Del("delkey" + strconv.Itoa(i))
	return err
}
func (w sdkWrap) incrSame() error { _, err := w.c.Incr("benchcounter"); return err }
func (w sdkWrap) incrDistinct(i int) error {
	_, err := w.c.Incr("inckey" + strconv.Itoa(i))
	return err
}
func (w sdkWrap) addSet() error { return w.c.AddSet("benchset", "member1") }
func (w sdkWrap) hasSet() error { _, err := w.c.HasSet("benchset", "member1"); return err }
func (w sdkWrap) mixed(i int) error {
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

func (w sdkWrap) pipelineMixed(depth int) error {
	cmds := make([]beat.Cmd, depth)
	for i := range cmds {
		cmds[i] = mixedCmds[i%len(mixedCmds)]
	}
	_, err := w.c.Pipeline(cmds)
	return err
}
func (w sdkWrap) close() { _ = w.c.Close() }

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
		c, err := beat.Connect(addr, 10*time.Second)
		if err != nil {
			return nil, err
		}
		return sdkWrap{c}, nil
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

func main() {
	addr := flag.String("addr", "127.0.0.1:5555", "server address")
	reps := flag.Int("reps", 5, "repetitions per workload (alternating order)")
	ops := flag.Int("ops", 20000, "operations per single-connection run")
	flag.Parse()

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
