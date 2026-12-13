package beat

import (
	"context"
	"sync"
	"time"
)

// MuxClient is a concurrent, auto-batching v2 client: many goroutines
// submit operations on ONE connection; a flusher coalesces everything
// queued in the same tick into a single write (no artificial delay),
// correlation ids (HAS_ID) demux replies, and PUSH frames are routed
// to Options.OnPush / the Subscribe channel. This is the shape for
// many-connection / high-concurrency programs: one socket, netpoller
// IO, no OS thread per waiter (the blocking-fd fast path is never
// used here, automatically).
//
// Ordering: frames execute in wire order on the connection (spec
// 9B); replies may be matched by id. A transport failure fails every
// in-flight request with MAYBE_COMMITTED — mutations are never
// auto-retried. Reconnect is explicit: DialMux again (subscriptions
// made through MuxClient.Subscribe are replayed by Reconnect).
type MuxClient struct {
	c    *Client
	addr string
	opts Options

	queue     chan *muxReq
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu       sync.Mutex
	pending  map[uint32]*muxReq // overflow only (ring full)
	ring     [16384]*muxReq     // pending by id & mask, the hot path
	nextID   uint32
	err      error // terminal transport error
	writeMu  sync.Mutex
	subs     []sub
	flushBuf []byte // flusher goroutine only
	quietBuf []*muxReq
}

var muxReqPool = sync.Pool{New: func() any {
	return &muxReq{res: make(chan muxRes, 1)}
}}

// putPendingLocked registers req under its id. Caller holds mu.
func (m *MuxClient) putPendingLocked(req *muxReq) {
	slot := &m.ring[req.id&(uint32(len(m.ring))-1)]
	if *slot == nil {
		*slot = req
		return
	}
	if m.pending == nil {
		m.pending = make(map[uint32]*muxReq)
	}
	m.pending[req.id] = req
}

// takePendingLocked removes and returns the req for id, or nil.
// Caller holds mu.
func (m *MuxClient) takePendingLocked(id uint32) *muxReq {
	slot := &m.ring[id&(uint32(len(m.ring))-1)]
	if *slot != nil && (*slot).id == id {
		req := *slot
		*slot = nil
		return req
	}
	req := m.pending[id]
	delete(m.pending, id)
	return req
}

// drainPendingLocked removes every pending req. Caller holds mu.
func (m *MuxClient) drainPendingLocked() []*muxReq {
	var out []*muxReq
	for i, req := range m.ring {
		if req != nil {
			out = append(out, req)
			m.ring[i] = nil
		}
	}
	for id, req := range m.pending {
		out = append(out, req)
		delete(m.pending, id)
	}
	return out
}

type muxReq struct {
	cmd Cmd
	id  uint32
	res chan muxRes
}

type muxRes struct {
	r   Result
	err error
}

// MuxOptions tunes DialMux.
type MuxOptions struct {
	Options
	// MaxBatch caps frames coalesced into one write (default 1024,
	// also bounded by the negotiated in-flight window).
	MaxBatch int
	// FlushWindow, when > 0, waits up to this long to coalesce
	// more same-tick submissions. Default 0 = no artificial delay
	// (spec: micro-batch same-tick calls only).
	FlushWindow time.Duration
	maxBatch    int
	flushWindow time.Duration
}

// DialMux connects and negotiates v2 (HAS_ID required). ProtocolAuto
// is upgraded to require v2: muxing needs correlation ids.
// Options.Timeout bounds dial + negotiation only: the reader
// goroutine owns the socket with no absolute deadline (a per-op
// deadline would kill the mux Timeout after dial). Use
// SubmitContext for per-operation deadlines.
func DialMux(addr string, mo MuxOptions) (*MuxClient, error) {
	opts := mo.Options
	opts.NoFastPath = true // reader goroutine + netpoller, by design
	if opts.Protocol == ProtocolAuto || opts.Protocol == ProtocolV2 {
		opts.Protocol = ProtocolV2Only
	}
	opts.FeaturesRequired |= FeatureHasID
	c, err := ConnectOptions(addr, opts)
	if err != nil {
		return nil, err
	}
	if c.wire != wireV221 || !c.hello.HasFeature(FeatureHasID) {
		_ = c.Close()
		return nil, &Error{Code: CodeFeature, State: NotExecuted, kind: KindServer,
			Message: "MuxClient requires v2 with HAS_ID"}
	}
	if c.conn != nil {
		_ = c.conn.SetDeadline(time.Time{})
		c.deadlineAt = time.Time{}
	}
	m := &MuxClient{
		c: c, addr: addr, opts: opts,
		queue: make(chan *muxReq, 4096),
		done:  make(chan struct{}),
	}
	mo.maxBatch = mo.MaxBatch
	if mo.maxBatch <= 0 {
		mo.maxBatch = 1024
	}
	if int(c.hello.MaxInflightFrames) > 0 && mo.maxBatch > int(c.hello.MaxInflightFrames) {
		mo.maxBatch = int(c.hello.MaxInflightFrames)
	}
	mo.flushWindow = mo.FlushWindow
	m.wg.Add(2)
	go m.flusher(mo)
	go m.reader()
	return m, nil
}

// Hello returns negotiated session info.
func (m *MuxClient) Hello() *HelloInfo { return m.c.hello }

// Submit runs one command and waits for its reply. Safe for
// concurrent use. QUIET commands complete once flushed (sent, not
// applied — see SetQuiet semantics).
func (m *MuxClient) Submit(cmd Cmd) (Result, error) {
	req := muxReqPool.Get().(*muxReq)
	req.cmd = cmd
	req.id = 0
	select {
	case m.queue <- req:
	case <-m.done:
		muxReqPool.Put(req)
		return Result{}, m.terminalErr()
	}
	select {
	case out := <-req.res:
		muxReqPool.Put(req)
		return out.r, out.err
	case <-m.done:
		// Terminal failure raced the queue send: the flusher may
		// be gone, so the req might never be answered. Not pooled:
		// a late answer may still land in req.res.
		select {
		case out := <-req.res:
			return out.r, out.err
		default:
			return Result{}, m.terminalErr()
		}
	}
}

// SubmitContext is Submit with cancellation. On ctx expiry it sends
// a best-effort CANCEL for the correlation id and returns a
// MAYBE_COMMITTED error wrapping ctx.Err(): the op may still apply.
func (m *MuxClient) SubmitContext(ctx context.Context, cmd Cmd) (Result, error) {
	req := muxReqPool.Get().(*muxReq)
	req.cmd = cmd
	req.id = 0
	select {
	case m.queue <- req:
	case <-m.done:
		muxReqPool.Put(req)
		return Result{}, m.terminalErr()
	case <-ctx.Done():
		muxReqPool.Put(req)
		return Result{}, &Error{State: NotExecuted, Message: "canceled before submit",
			cause: ctx.Err(), kind: KindCanceled}
	}
	select {
	case out := <-req.res:
		muxReqPool.Put(req)
		return out.r, out.err
	case <-m.done:
		select {
		case out := <-req.res:
			return out.r, out.err
		default:
			return Result{}, m.terminalErr()
		}
	case <-ctx.Done():
		// Not pooled: the late reply may still land in req.res.
		m.cancel(req)
		return Result{}, &Error{State: MaybeCommitted, Message: "canceled in flight",
			cause: ctx.Err(), kind: KindCanceled}
	}
}

func (m *MuxClient) cancel(req *muxReq) {
	m.mu.Lock()
	id := req.id
	if id != 0 {
		m.takePendingLocked(id)
	}
	m.mu.Unlock()
	if id == 0 {
		return
	}
	// Best-effort CANCEL frame; its INT reply is demuxed to a
	// throwaway pending entry by the reader.
	creq := &muxReq{cmd: Cancel(id), res: make(chan muxRes, 1)}
	select {
	case m.queue <- creq:
	default:
	}
}

func (m *MuxClient) terminalErr() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return m.err
	}
	return ErrClosed
}

func (m *MuxClient) flusher(mo MuxOptions) {
	defer m.wg.Done()
	batch := make([]*muxReq, 0, 64)
	for {
		batch = batch[:0]
		select {
		case <-m.done:
			return
		case req := <-m.queue:
			batch = append(batch, req)
		}
		// Same-tick coalescing: drain everything already queued.
		if mo.flushWindow > 0 {
			t := time.NewTimer(mo.flushWindow)
		drainTimed:
			for len(batch) < mo.maxBatch {
				select {
				case req := <-m.queue:
					batch = append(batch, req)
				case <-t.C:
					break drainTimed
				case <-m.done:
					t.Stop()
					return
				}
			}
			t.Stop()
		} else {
		drain:
			for len(batch) < mo.maxBatch {
				select {
				case req := <-m.queue:
					batch = append(batch, req)
				default:
					break drain
				}
			}
		}
		if !m.flush(batch) {
			return
		}
	}
}

// flush encodes and writes one batch. Returns false when terminal.
func (m *MuxClient) flush(batch []*muxReq) bool {
	buf := m.flushBuf[:0]
	m.mu.Lock()
	if m.err != nil {
		err := m.err
		m.mu.Unlock()
		for _, req := range batch {
			req.res <- muxRes{err: err}
		}
		return false
	}
	for _, req := range batch {
		m.nextID++
		if m.nextID == 0 {
			m.nextID++
		}
		req.id = m.nextID
		if !req.cmd.opts.Quiet {
			m.putPendingLocked(req)
		}
	}
	m.mu.Unlock()

	// Collect quiet reqs before the write: after it, replies may
	// complete reqs and submitters may pool+reuse them, so the
	// flusher must not touch batch reqs again.
	quiet := m.quietBuf[:0]
	for _, req := range batch {
		if noOpts(req.cmd) {
			if nb, ok := m.c.fastEncodeSimpleID(buf, req.cmd, req.id, true); ok {
				buf = nb
				continue
			}
		}
		var err error
		buf, err = m.c.encodeCmdV2(buf, req.cmd, req.id, true)
		if err != nil {
			m.mu.Lock()
			m.takePendingLocked(req.id)
			m.mu.Unlock()
			req.res <- muxRes{err: err}
			continue
		}
		if req.cmd.opts.Quiet {
			quiet = append(quiet, req)
		}
	}
	m.quietBuf = quiet
	m.flushBuf = buf
	if len(buf) == 0 {
		return true
	}
	m.writeMu.Lock()
	err := m.c.writeAll(buf)
	m.writeMu.Unlock()
	if err != nil {
		m.fail(clientErr(Kind(err), MaybeCommitted, "mux write failed", wrapIO(err)))
		return false
	}
	for _, req := range quiet {
		req.res <- muxRes{r: Result{DurabilityAchieved: -1}}
	}
	return true
}

func (m *MuxClient) reader() {
	defer m.wg.Done()
	for {
		f, err := m.c.readReplyV221()
		if err != nil {
			select {
			case <-m.done:
				return
			default:
			}
			m.fail(clientErr(Kind(err), MaybeCommitted, "mux read failed", wrapIO(err)))
			return
		}
		if !f.hasID {
			continue // unsolicited; stream stays in sync by framing
		}
		m.mu.Lock()
		req := m.takePendingLocked(f.id)
		m.mu.Unlock()
		if req == nil {
			continue // canceled earlier; drop late reply
		}
		var r Result
		resultFromFrame(req.cmd, f, &r)
		req.res <- muxRes{r: r, err: r.Err}
	}
}

// fail terminates the mux: all pending get err, transport closes.
func (m *MuxClient) fail(err error) {
	m.mu.Lock()
	if m.err == nil {
		m.err = err
	}
	pending := m.drainPendingLocked()
	m.mu.Unlock()
	for _, req := range pending {
		req.res <- muxRes{err: err}
	}
	m.Close()
}

// Close shuts the mux down. In-flight requests fail MAYBE_COMMITTED.
func (m *MuxClient) Close() error {
	var err error
	m.closeOnce.Do(func() {
		close(m.done)
		m.mu.Lock()
		if m.err == nil {
			m.err = clientErr(KindClosed, MaybeCommitted, "mux closed", ErrClosed)
		}
		pending := m.drainPendingLocked()
		termErr := m.err
		m.mu.Unlock()
		for _, req := range pending {
			req.res <- muxRes{err: termErr}
		}
		// Reader/flusher goroutines own the client; close only
		// the socket so their IO fails, without mutating client
		// fields under them (no QUIT handshake on a mux).
		if m.c.conn != nil {
			err = m.c.conn.Close()
		} else {
			err = m.c.Close()
		}
	})
	return err
}

// Reconnect redials, renegotiates and resubscribes after a failure.
// In-flight requests from before the failure already errored
// MAYBE_COMMITTED and are never replayed. Not safe to call
// concurrently with Submit.
func (m *MuxClient) Reconnect(ctx context.Context, policy Backoff) error {
	_ = m.Close()
	m.wg.Wait()
	var c *Client
	var err error
	policy = policy.normalized()
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		c, err = ConnectOptions(m.addr, m.opts)
		if err == nil {
			break
		}
		if attempt == policy.MaxAttempts || !DialRetryable(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(policy.delay(attempt)):
		}
	}
	subs := m.subs
	m.c = c
	m.queue = make(chan *muxReq, 4096)
	m.done = make(chan struct{})
	m.closeOnce = sync.Once{}
	m.nextID = 0
	m.err = nil
	m.wg = sync.WaitGroup{}
	m.wg.Add(2)
	go m.flusher(MuxOptions{maxBatch: 1024})
	go m.reader()
	m.subs = subs
	for _, s := range subs {
		cmd := SubscribeCmd(s.channel)
		if s.pattern {
			cmd = PSubscribeCmd(s.channel)
		}
		if _, err := m.Submit(cmd); err != nil {
			return err
		}
	}
	if m.opts.OnReconnect != nil {
		if err := m.opts.OnReconnect(m.c); err != nil {
			return err
		}
	}
	return nil
}

// Subscribe registers a subscription; pushes go to Options.OnPush
// (required for mux, since replies are read by the reader goroutine).
func (m *MuxClient) Subscribe(channel string) error {
	if _, err := m.Submit(SubscribeCmd(channel)); err != nil {
		return err
	}
	m.subs = appendUnique(m.subs, sub{channel: channel})
	return nil
}

func (m *MuxClient) PSubscribe(pattern string) error {
	if _, err := m.Submit(PSubscribeCmd(pattern)); err != nil {
		return err
	}
	m.subs = appendUnique(m.subs, sub{channel: pattern, pattern: true})
	return nil
}

// Convenience wrappers.
func (m *MuxClient) Get(key string) (string, bool, error) {
	r, err := m.Submit(Get(key))
	return r.Value, r.Found, err
}

func (m *MuxClient) Set(key, value string) error {
	_, err := m.Submit(Set(key, value))
	return err
}

func (m *MuxClient) Incr(key string) (int64, error) {
	r, err := m.Submit(Incr(key))
	return r.Total, err
}

func (m *MuxClient) Ping() error {
	_, err := m.Submit(Ping())
	return err
}
