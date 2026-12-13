// Command winbench is the 10-workload raw-vs-SDK scorecard:
// seq GET, seq SET, seq INCR, mixed, pipeline10, pipeline100,
// batch100, concurrent50, pool, pubsub.
//
// Raw side is a competent hand-written Go client: net.Conn,
// prebuilt frames (pipeline/batch blobs built once), buffered
// zero-copy reply scan, borrowed value strings (alias the read
// buffer, valid until the next read). It materializes the same
// results the SDK returns (value / int / bool), just borrowed.
// SDK side uses the best public API for each shape (prepared
// pipeline/batch where the raw side is prebuilt, MuxClient for
// concurrent50, Pool for pool, dedicated Subscription for pubsub).
//
// Same server, same run, alternating order per rep, median of
// reps reported with the rep range and paired-win count.
// Throughput, p50/p99 (per op; per round for pipeline/batch,
// per publish for pubsub), errors, allocs+B/op (MemStats),
// client CPU% (getrusage, 100% = one core), RSS.
//
// Usage: start a server (real beat-zig v2 or bench/mockserver),
// then: go run ./bench/winbench -addr 127.0.0.1:16555 -reps 5
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

var (
	addr    = flag.String("addr", "127.0.0.1:16555", "server address")
	reps    = flag.Int("reps", 5, "repetitions (median reported)")
	scale   = flag.Int("scale", 1, "ops scale multiplier")
	only    = flag.String("only", "", "comma list of workload names to run")
	cpuProf = flag.String("cpuprofile", "", "write CPU profile to file")
	seqNet  = flag.Bool("seqnet", false, "seq/pipeline SDK client on netpoller instead of blocking fd")
	poolNet = flag.Bool("poolnet", false, "pool clients on netpoller (NoFastPath) instead of blocking fd")
	poolFD  = flag.Bool("poolfd", false, "pool clients on blocking fd (ForceFastPath)")
	owned   = flag.Bool("owned", false, "SDK owned-copy results instead of borrowed (Get/ExecPrepared vs GetView/ExecPreparedBorrowed)")
	value   = "0123456789abcdef"
	key     = "benchkey"
	ctr     = "benchctr"
)

// ---------- raw client: prebuilt frames, zero-copy scan ----------

func frame(op byte, k, args []byte) []byte {
	out := []byte{op, 0, byte(len(k)), byte(len(k) >> 8)}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(k)+len(args)))
	out = append(out, k...)
	return append(out, args...)
}

func member(m string) []byte {
	return append(binary.LittleEndian.AppendUint16(nil, uint16(len(m))), m...)
}

var (
	fGet     = frame(0x02, []byte(key), nil)
	fSet     = frame(0x03, []byte(key), []byte(value))
	fIncr    = frame(0x05, []byte(ctr), nil)
	fAddSet  = frame(0x09, []byte("benchset"), member("m1"))
	fHasSet  = frame(0x0B, []byte("benchset"), member("m1"))
	fPublish = frame(0x12, []byte("benchchan-raw"), []byte(value))
	fSub     = frame(0x13, []byte("benchchan-raw"), nil)
)

func blob(f []byte, n int) []byte {
	out := make([]byte, 0, len(f)*n)
	for i := 0; i < n; i++ {
		out = append(out, f...)
	}
	return out
}

func batchBlob(f []byte, n int) []byte {
	sub := blob(f, n)
	out := []byte{0x17, 0x04, 0, 0}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(sub)))
	return append(out, sub...)
}

type raw struct {
	conn   net.Conn
	buf    []byte
	lo, hi int
	vals   []string
}

func dialRaw() (*raw, error) {
	conn, err := net.DialTimeout("tcp", *addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	_ = conn.(*net.TCPConn).SetNoDelay(true)
	c := &raw{conn: conn, buf: make([]byte, 65536), vals: make([]string, 100)}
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
	if _, _, err := c.readFrame(); err != nil {
		return nil, err
	}
	return c, nil
}

// readFrame returns reply type and body (borrowed, ext stripped).
func (c *raw) readFrame() (byte, []byte, error) {
	for {
		if c.hi-c.lo >= 8 {
			flags := c.buf[c.lo+1]
			bodyLen := int(binary.LittleEndian.Uint32(c.buf[c.lo+4:]))
			total := 8 + bodyLen
			off := 8
			if flags&0x02 != 0 {
				total += 4
				off += 4
			}
			if c.hi-c.lo >= total {
				typ := c.buf[c.lo]
				body := c.buf[c.lo+off : c.lo+total]
				if flags&0x10 != 0 && len(body) >= 2 {
					body = body[int(binary.LittleEndian.Uint16(body)):]
				}
				c.lo += total
				if c.lo == c.hi {
					c.lo, c.hi = 0, 0
				}
				return typ, body, nil
			}
		}
		if c.lo > 0 {
			c.hi = copy(c.buf, c.buf[c.lo:c.hi])
			c.lo = 0
		}
		n, err := c.conn.Read(c.buf[c.hi:])
		if err != nil {
			return 0, nil, err
		}
		c.hi += n
	}
}

func borrowed(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

func (c *raw) do(f []byte) (byte, []byte, error) {
	if _, err := c.conn.Write(f); err != nil {
		return 0, nil, err
	}
	return c.readFrame()
}

func (c *raw) get() error {
	typ, body, err := c.do(fGet)
	if err != nil {
		return err
	}
	if typ != 0x01 || borrowed(body) != value {
		return fmt.Errorf("bad get typ=%d val=%q", typ, body)
	}
	return nil
}

func (c *raw) set() error {
	typ, _, err := c.do(fSet)
	if err == nil && typ != 0x00 {
		err = fmt.Errorf("bad set typ=%d", typ)
	}
	return err
}

func (c *raw) incr() error {
	typ, body, err := c.do(fIncr)
	if err == nil && (typ != 0x02 || len(body) != 8) {
		err = fmt.Errorf("bad incr typ=%d", typ)
	}
	if err == nil {
		_ = int64(binary.LittleEndian.Uint64(body))
	}
	return err
}

func (c *raw) mixed() error {
	if err := c.set(); err != nil {
		return err
	}
	if err := c.get(); err != nil {
		return err
	}
	if err := c.incr(); err != nil {
		return err
	}
	typ, body, err := c.do(fAddSet)
	if err != nil || typ != 0x02 || len(body) != 8 {
		return fmt.Errorf("bad addset %v typ=%d", err, typ)
	}
	typ, body, err = c.do(fHasSet)
	if err != nil || typ != 0x03 || len(body) != 1 || body[0] != 1 {
		return fmt.Errorf("bad hasset %v typ=%d", err, typ)
	}
	return nil
}

func (c *raw) pipeline(n int) error {
	if _, err := c.conn.Write(blobCache[n]); err != nil {
		return err
	}
	for i := 0; i < n; i++ {
		typ, body, err := c.readFrame()
		if err != nil {
			return err
		}
		if typ != 0x01 {
			return fmt.Errorf("bad pipeline typ=%d", typ)
		}
		c.vals[i] = borrowed(body)
	}
	if c.vals[n-1] != value {
		return fmt.Errorf("bad pipeline value")
	}
	return nil
}

func (c *raw) batch100() error {
	if _, err := c.conn.Write(batchCache); err != nil {
		return err
	}
	typ, body, err := c.readFrame()
	if err != nil {
		return err
	}
	if typ != 0x09 {
		return fmt.Errorf("bad batch typ=%d", typ)
	}
	// Parse 100 slots in place, borrowed values.
	n := 0
	for len(body) > 0 {
		flags := body[1]
		bodyLen := int(binary.LittleEndian.Uint32(body[4:]))
		total := 8 + bodyLen
		off := 8
		if flags&0x02 != 0 {
			total += 4
			off += 4
		}
		slot := body[off:total]
		if flags&0x10 != 0 && len(slot) >= 2 {
			slot = slot[int(binary.LittleEndian.Uint16(slot)):]
		}
		if body[0] != 0x01 {
			return fmt.Errorf("bad batch slot typ=%d", body[0])
		}
		c.vals[n] = borrowed(slot)
		n++
		body = body[total:]
	}
	if n != 100 || c.vals[99] != value {
		return fmt.Errorf("bad batch n=%d", n)
	}
	return nil
}

var (
	blobCache  = map[int][]byte{10: blob(fGet, 10), 100: blob(fGet, 100)}
	batchCache = batchBlob(fGet, 100)
)

// ---------- harness ----------

type repResult struct {
	opsPer    float64
	wall      time.Duration
	p50, p99  time.Duration
	errs      int
	cpuPct    float64
	allocsPer float64
	bytesPer  float64
	rssMB     float64
}

type workload struct {
	name   string
	ops    int // counted ops per rep
	rounds int // rounds per rep (ops = rounds * ops-per-round)
	// run executes n rounds, returns errors and latency samples.
	// Reps are block-interleaved: raw and SDK alternate blocks of
	// blockRounds within one rep, so load drift on a shared box
	// hits both sides equally instead of deciding the rep.
	runRaw, runSDK   func(n int) (int, []time.Duration)
	blockRounds      int
	warmRaw, warmSDK func()
}

func cpuTime() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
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

// runPair runs one block-interleaved rep for both sides and
// returns their results. Order alternates per block and per rep.
func runPair(w workload, rep int) (repResult, repResult) {
	rounds := w.ops // rounds == ops for seq; scaled below by caller ops/rounds
	_ = rounds
	type acc struct {
		wall   time.Duration
		cpu    time.Duration
		errs   int
		durs   []time.Duration
		malloc uint64
		bytes  uint64
	}
	var accs [2]acc
	runtime.GC()
	block := w.blockRounds
	if block <= 0 {
		block = w.rounds
	}
	done := 0
	bi := 0
	for done < w.rounds {
		n := min(block, w.rounds-done)
		order := [2]int{0, 1}
		if (bi+rep)%2 == 1 {
			order = [2]int{1, 0}
		}
		for _, side := range order {
			var m0, m1 runtime.MemStats
			runtime.ReadMemStats(&m0)
			cpu0 := cpuTime()
			start := time.Now()
			var errs int
			var durs []time.Duration
			if side == 0 {
				errs, durs = w.runRaw(n)
			} else {
				errs, durs = w.runSDK(n)
			}
			accs[side].wall += time.Since(start)
			accs[side].cpu += cpuTime() - cpu0
			runtime.ReadMemStats(&m1)
			accs[side].malloc += m1.Mallocs - m0.Mallocs
			accs[side].bytes += m1.TotalAlloc - m0.TotalAlloc
			accs[side].errs += errs
			accs[side].durs = append(accs[side].durs, durs...)
		}
		done += n
		bi++
	}
	mk := func(a acc) repResult {
		sort.Slice(a.durs, func(i, j int) bool { return a.durs[i] < a.durs[j] })
		p := func(q float64) time.Duration {
			if len(a.durs) == 0 {
				return 0
			}
			i := int(q * float64(len(a.durs)))
			if i >= len(a.durs) {
				i = len(a.durs) - 1
			}
			return a.durs[i]
		}
		return repResult{
			opsPer:    float64(w.ops) / a.wall.Seconds(),
			wall:      a.wall,
			p50:       p(0.50),
			p99:       p(0.99),
			errs:      a.errs,
			cpuPct:    100 * float64(a.cpu) / float64(a.wall),
			allocsPer: float64(a.malloc) / float64(w.ops),
			bytesPer:  float64(a.bytes) / float64(w.ops),
			rssMB:     rssMB(),
		}
	}
	return mk(accs[0]), mk(accs[1])
}

// seqRun times n rounds of op (1 counted op per round unless the
// workload's ops already accounts for a cycle).
func seqRun(op func() error) func(n int) (int, []time.Duration) {
	return func(n int) (int, []time.Duration) {
		durs := make([]time.Duration, 0, n)
		errs := 0
		for i := 0; i < n; i++ {
			t0 := time.Now()
			if err := op(); err != nil {
				errs++
			}
			durs = append(durs, time.Since(t0))
		}
		return errs, durs
	}
}

func medianRep(rs []repResult) repResult {
	sorted := append([]repResult(nil), rs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].opsPer < sorted[j].opsPer })
	return sorted[len(sorted)/2]
}

func main() {
	flag.Parse()
	if *cpuProf != "" {
		f, err := os.Create(*cpuProf)
		if err != nil {
			fmt.Println(err)
			os.Exit(1)
		}
		defer f.Close()
		_ = pprof.StartCPUProfile(f)
		defer pprof.StopCPUProfile()
	}
	sdkOpts := beat.Options{Timeout: 10 * time.Second, Protocol: beat.ProtocolV2Only}
	seed, err := beat.ConnectOptions(*addr, sdkOpts)
	if err != nil {
		fmt.Println("seed connect failed (server up? v2?):", err)
		os.Exit(1)
	}
	fmt.Printf("server wire=%s proto=%d fastpath=%v hello=%+v\n",
		seed.Wire(), seed.Proto(), seed.FastPath(), seed.Hello())
	if err := seed.Set(key, value); err != nil {
		fmt.Println("seed set:", err)
		os.Exit(1)
	}
	_ = seed.Close()

	sc := *scale
	seqN := 20000 * sc
	mixN := 4000 * sc // cycles of 5
	pipe10N := 2000 * sc
	pipe100N := 400 * sc
	concTotal := 50000 * sc
	pubN := 15000 * sc

	want := map[string]bool{}
	if *only != "" {
		for _, s := range strings.Split(*only, ",") {
			want[s] = true
		}
	}
	wins, ran := 0, 0
	// Stages: clients of one stage close before the next stage
	// dials, so the SDK fast-path budget serves the stage being
	// measured (not idle clients from another workload).
	runStage := func(list []workload) {
		for _, w := range list {
			if len(want) > 0 && !want[w.name] {
				continue
			}
			ran++
			if w.warmRaw != nil {
				w.warmRaw()
			}
			if w.warmSDK != nil {
				w.warmSDK()
			}
			var rawReps, sdkReps []repResult
			paired := 0
			for rep := 0; rep < *reps; rep++ {
				rr, sr := runPair(w, rep)
				rawReps = append(rawReps, rr)
				sdkReps = append(sdkReps, sr)
				if sr.opsPer > rr.opsPer {
					paired++
				}
			}
			rm, sm := medianRep(rawReps), medianRep(sdkReps)
			rMin, rMax := rawReps[0].opsPer, rawReps[0].opsPer
			sMin, sMax := sdkReps[0].opsPer, sdkReps[0].opsPer
			for _, r := range rawReps {
				rMin, rMax = min(rMin, r.opsPer), max(rMax, r.opsPer)
			}
			for _, r := range sdkReps {
				sMin, sMax = min(sMin, r.opsPer), max(sMax, r.opsPer)
			}
			// Verdict on aggregate throughput (total ops / total
			// wall across reps): median-of-reps discards most of
			// the sample on a noisy shared box. Both reported.
			var rWall, sWall time.Duration
			for _, r := range rawReps {
				rWall += r.wall
			}
			for _, r := range sdkReps {
				sWall += r.wall
			}
			rAgg := float64(w.ops**reps) / rWall.Seconds()
			sAgg := float64(w.ops**reps) / sWall.Seconds()
			verdict := "LOSE"
			if sAgg > rAgg {
				verdict = "WIN"
				wins++
			}
			fmt.Printf("%s %s sdk agg %+.1f%% (%.0f vs %.0f ops/s) median %+.1f%% paired %d/%d\n",
				w.name, verdict, 100*(sAgg/rAgg-1), sAgg, rAgg,
				100*(sm.opsPer/rm.opsPer-1), paired, *reps)
			fmt.Printf("  raw %9.0f ops/s [%0.0f..%0.0f] p50 %s p99 %s errs %d cpu %.0f%% alloc %.2f/op %.0fB/op rss %.0fMB\n",
				rm.opsPer, rMin, rMax, rm.p50.Round(time.Microsecond), rm.p99.Round(time.Microsecond),
				rm.errs, rm.cpuPct, rm.allocsPer, rm.bytesPer, rm.rssMB)
			fmt.Printf("  sdk %9.0f ops/s [%0.0f..%0.0f] p50 %s p99 %s errs %d cpu %.0f%% alloc %.2f/op %.0fB/op rss %.0fMB\n",
				sm.opsPer, sMin, sMax, sm.p50.Round(time.Microsecond), sm.p99.Round(time.Microsecond),
				sm.errs, sm.cpuPct, sm.allocsPer, sm.bytesPer, sm.rssMB)
		}
	}
	warm := func(n int, op func() error) func() {
		return func() {
			for i := 0; i < n; i++ {
				_ = op()
			}
		}
	}

	// ---- stage 1: sequential / mixed / pipeline / batch ----
	rc, err := dialRaw()
	if err != nil {
		fmt.Println("raw dial:", err)
		os.Exit(1)
	}
	seqOpts := sdkOpts
	seqOpts.NoFastPath = *seqNet
	sc1, err := beat.ConnectOptions(*addr, seqOpts)
	if err != nil {
		fmt.Println("sdk dial:", err)
		os.Exit(1)
	}
	fmt.Printf("sdk seq client fastpath=%v budget=%d gomaxprocs=%d reps=%d scale=%d\n",
		sc1.FastPath(), beat.FastPathBudget(), runtime.GOMAXPROCS(0), *reps, sc)
	cmds10 := make([]beat.Cmd, 10)
	cmds100 := make([]beat.Cmd, 100)
	for i := range cmds10 {
		cmds10[i] = beat.Get(key)
	}
	for i := range cmds100 {
		cmds100[i] = beat.Get(key)
	}
	res10 := make([]beat.Result, 10)
	res100 := make([]beat.Result, 100)
	prep10, err := sc1.PreparePipeline(cmds10)
	if err != nil {
		fmt.Println("prepare10:", err)
		os.Exit(1)
	}
	prep100, err := sc1.PreparePipeline(cmds100)
	if err != nil {
		fmt.Println("prepare100:", err)
		os.Exit(1)
	}
	prepBatch, err := sc1.PrepareBatch(cmds100)
	if err != nil {
		fmt.Println("prepareBatch:", err)
		os.Exit(1)
	}
	sdkGet := func() error {
		var v string
		var found bool
		var err error
		if *owned {
			v, found, err = sc1.Get(key)
		} else {
			v, found, err = sc1.GetView(key)
		}
		if err == nil && (!found || v != value) {
			err = fmt.Errorf("bad sdk get %q %v", v, found)
		}
		return err
	}
	sdkSet := func() error { return sc1.Set(key, value) }
	sdkIncr := func() error { _, e := sc1.Incr(ctr); return e }
	sdkMixed := func() error {
		if err := sc1.Set(key, value); err != nil {
			return err
		}
		if err := sdkGet(); err != nil {
			return err
		}
		if _, err := sc1.Incr(ctr); err != nil {
			return err
		}
		if err := sc1.AddSet("benchset", "m1"); err != nil {
			return err
		}
		ok, err := sc1.HasSet("benchset", "m1")
		if err == nil && !ok {
			err = fmt.Errorf("hasset false")
		}
		return err
	}
	execPrep := sc1.ExecPreparedBorrowed
	if *owned {
		execPrep = sc1.ExecPrepared
	}
	sdkPipe10 := func() error { _, e := execPrep(prep10, res10); return e }
	sdkPipe100 := func() error { _, e := execPrep(prep100, res100); return e }
	sdkBatch := func() error { _, e := execPrep(prepBatch, res100); return e }
	runStage([]workload{
		{"seq-get", seqN, seqN, seqRun(rc.get), seqRun(sdkGet), 500, warm(300, rc.get), warm(300, sdkGet)},
		{"seq-set", seqN, seqN, seqRun(rc.set), seqRun(sdkSet), 500, warm(300, rc.set), warm(300, sdkSet)},
		{"seq-incr", seqN, seqN, seqRun(rc.incr), seqRun(sdkIncr), 500, warm(300, rc.incr), warm(300, sdkIncr)},
		{"mixed", mixN * 5, mixN, seqRun(rc.mixed), seqRun(sdkMixed), 100, warm(100, rc.mixed), warm(100, sdkMixed)},
		{"pipeline10", pipe10N * 10, pipe10N, seqRun(func() error { return rc.pipeline(10) }),
			seqRun(sdkPipe10), 100, warm(50, func() error { return rc.pipeline(10) }), warm(50, sdkPipe10)},
		{"pipeline100", pipe100N * 100, pipe100N, seqRun(func() error { return rc.pipeline(100) }),
			seqRun(sdkPipe100), 10, warm(20, func() error { return rc.pipeline(100) }), warm(20, sdkPipe100)},
		{"batch100", pipe100N * 100, pipe100N, seqRun(rc.batch100),
			seqRun(sdkBatch), 10, warm(20, rc.batch100), warm(20, sdkBatch)},
	})
	_ = sc1.Close()
	_ = rc.conn.Close()

	// ---- stage 2: concurrent50 (mux) + pool ----
	rawConns := make([]*raw, 50)
	for i := range rawConns {
		rawConns[i], err = dialRaw()
		if err != nil {
			fmt.Println("raw conc dial:", err)
			os.Exit(1)
		}
	}
	mux, err := beat.DialMux(*addr, beat.MuxOptions{Options: sdkOpts})
	if err != nil {
		fmt.Println("mux dial:", err)
		os.Exit(1)
	}
	concRun := func(get func(g int) error) func(n int) (int, []time.Duration) {
		return func(n int) (int, []time.Duration) {
			per := n / 50
			durs := make([][]time.Duration, 50)
			errs := make([]int, 50)
			var wg sync.WaitGroup
			for g := 0; g < 50; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					durs[g] = make([]time.Duration, 0, per)
					for i := 0; i < per; i++ {
						t0 := time.Now()
						if err := get(g); err != nil {
							errs[g]++
						}
						durs[g] = append(durs[g], time.Since(t0))
					}
				}(g)
			}
			wg.Wait()
			var all []time.Duration
			te := 0
			for g := range durs {
				all = append(all, durs[g]...)
				te += errs[g]
			}
			return te, all
		}
	}
	rawPool := make(chan *raw, 8)
	for i := 0; i < 8; i++ {
		c, err := dialRaw()
		if err != nil {
			fmt.Println("raw pool dial:", err)
			os.Exit(1)
		}
		rawPool <- c
	}
	poolOpts := sdkOpts
	poolOpts.NoFastPath = *poolNet
	poolOpts.ForceFastPath = *poolFD
	pool, err := beat.NewPool(beat.PoolOptions{Addr: *addr, Options: poolOpts, Size: 8, Prewarm: true})
	if err != nil {
		fmt.Println("pool:", err)
		os.Exit(1)
	}
	poolRun := func(get func() error) func(n int) (int, []time.Duration) {
		return func(n int) (int, []time.Duration) {
			per := n / 50
			durs := make([][]time.Duration, 50)
			errs := make([]int, 50)
			var wg sync.WaitGroup
			for g := 0; g < 50; g++ {
				wg.Add(1)
				go func(g int) {
					defer wg.Done()
					durs[g] = make([]time.Duration, 0, per)
					for i := 0; i < per; i++ {
						t0 := time.Now()
						if err := get(); err != nil {
							errs[g]++
						}
						durs[g] = append(durs[g], time.Since(t0))
					}
				}(g)
			}
			wg.Wait()
			var all []time.Duration
			te := 0
			for g := range durs {
				all = append(all, durs[g]...)
				te += errs[g]
			}
			return te, all
		}
	}
	rawPoolGet := func() error {
		c := <-rawPool
		err := c.get()
		rawPool <- c
		return err
	}
	sdkPoolGet := func() error {
		if *owned {
			v, found, err := pool.Get(context.Background(), key)
			if err == nil && (!found || v != value) {
				err = fmt.Errorf("bad pool get")
			}
			return err
		}
		// Borrowed value used before Release: safe, zero-copy.
		c, err := pool.Acquire(context.Background())
		if err != nil {
			return err
		}
		v, found, err := c.GetView(key)
		if err == nil && (!found || v != value) {
			err = fmt.Errorf("bad pool get")
		}
		pool.Release(c)
		return err
	}
	runStage([]workload{
		{"concurrent50", concTotal, concTotal,
			concRun(func(g int) error { return rawConns[g].get() }),
			concRun(func(g int) error {
				v, found, err := mux.Get(key)
				if err == nil && (!found || v != value) {
					err = fmt.Errorf("bad mux get")
				}
				return err
			}),
			5000,
			warm(200, func() error { return rawConns[0].get() }),
			warm(200, func() error { _, _, e := mux.Get(key); return e })},
		{"pool", concTotal, concTotal, poolRun(rawPoolGet), poolRun(sdkPoolGet), 5000,
			warm(200, rawPoolGet), warm(200, sdkPoolGet)},
	})
	_ = mux.Close()
	pool.Close()
	for _, c := range rawConns {
		_ = c.conn.Close()
	}
	for i := 0; i < 8; i++ {
		_ = (<-rawPool).conn.Close()
	}

	// ---- stage 3: pubsub ----
	rawSub, err := dialRaw()
	if err != nil {
		fmt.Println("raw sub dial:", err)
		os.Exit(1)
	}
	if typ, _, err := rawSub.do(fSub); err != nil || typ != 0x00 {
		fmt.Println("raw subscribe:", typ, err)
		os.Exit(1)
	}
	rawPub, err := dialRaw()
	if err != nil {
		fmt.Println("raw pub dial:", err)
		os.Exit(1)
	}
	var rawDelivered atomic.Int64
	go func() {
		for {
			typ, body, err := rawSub.readFrame()
			if err != nil {
				return
			}
			if typ == 0x08 {
				p := 2 + int(binary.LittleEndian.Uint16(body))
				p += 2 + int(binary.LittleEndian.Uint16(body[p:]))
				p += 16
				if borrowed(body[p:]) == value {
					rawDelivered.Add(1)
				}
			}
		}
	}()
	// SDK pubsub best shape: MuxClient subscription with OnPush
	// inline in the reader goroutine (no channel hop). The
	// dedicated Subscription/Messages() API is the ergonomic
	// shape; raw counts inline in its reader too.
	var sdkDelivered atomic.Int64
	muxSubOpts := sdkOpts
	muxSubOpts.OnPush = func(p beat.Push) {
		if borrowed(p.Payload) == value {
			sdkDelivered.Add(1)
		}
	}
	muxSub, err := beat.DialMux(*addr, beat.MuxOptions{Options: muxSubOpts})
	if err != nil {
		fmt.Println("sdk mux subscribe dial:", err)
		os.Exit(1)
	}
	defer muxSub.Close()
	if err := muxSub.Subscribe("benchchan-sdk"); err != nil {
		fmt.Println("sdk subscribe:", err)
		os.Exit(1)
	}
	sdkPub, err := beat.ConnectOptions(*addr, sdkOpts)
	if err != nil {
		fmt.Println("sdk pub dial:", err)
		os.Exit(1)
	}
	fmt.Printf("sdk pub client fastpath=%v\n", sdkPub.FastPath())
	pubRun := func(publish func() error, delivered *atomic.Int64) func(n int) (int, []time.Duration) {
		return func(n int) (int, []time.Duration) {
			base := delivered.Load()
			durs := make([]time.Duration, 0, n)
			errs := 0
			for i := 0; i < n; i++ {
				t0 := time.Now()
				if err := publish(); err != nil {
					errs++
				}
				durs = append(durs, time.Since(t0))
			}
			deadline := time.Now().Add(30 * time.Second)
			for delivered.Load()-base < int64(n) && time.Now().Before(deadline) {
				time.Sleep(50 * time.Microsecond)
			}
			if got := delivered.Load() - base; got < int64(n) {
				errs += int(int64(n) - got)
			}
			return errs, durs
		}
	}
	rawPublish := func() error {
		typ, body, err := rawPub.do(fPublish)
		if err == nil && (typ != 0x02 || len(body) != 8) {
			err = fmt.Errorf("bad publish typ=%d", typ)
		}
		return err
	}
	sdkPublish := func() error {
		n, err := sdkPub.Publish("benchchan-sdk", value)
		if err == nil && n < 1 {
			err = fmt.Errorf("publish receivers=%d", n)
		}
		return err
	}
	runStage([]workload{
		{"pubsub", pubN, pubN, pubRun(rawPublish, &rawDelivered), pubRun(sdkPublish, &sdkDelivered), 1000,
			warm(200, rawPublish), warm(200, sdkPublish)},
	})
	fmt.Printf("score %d/%d\n", wins, ran)
}
