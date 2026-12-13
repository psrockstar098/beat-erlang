// Package beat is the Go client SDK for the beat-erlang protocol.
// Design: docs/sdk.md in the repo root. Pure Go, no cgo.
//
// One connection per Client; a Client is not safe for concurrent use
// (use one per goroutine, or a Pool). No hidden retries: a failed
// write may or may not have applied. Patterns in this package:
// Pool (bounded concurrent checkout), DialWithBackoff and
// Client.Reconnect (opt-in, dial-only retry), *Context methods
// (deadline/cancellation), Batch + PipelineInto (pipelining),
// Options.TLS (mTLS), and a typed error taxonomy (Kind) in lockstep
// with the C SDK. See docs/sdk.md.
//
// Fast path (Linux): Connect takes over the socket fd and does
// blocking read/write syscalls directly, bypassing Go's netpoller
// park/wakeup per operation. (SO_BUSY_POLL is opt-in via Options:
// measured here it stole CPU from the server on write workloads.)
// Measured
// against a competent hand-written raw Go client (net.Conn + bufio,
// prebuilt lines): the SDK is faster on most workloads and leaner
// per connection (see docs/sdk.md). Trade-off: a goroutine blocked
// waiting for a reply holds an OS thread, so thousands of in-flight
// clients thrash where the netpoller scales. That is handled by an
// auto-switch (fastpath.go): only the first FastPathBudget live
// clients (default 2 per core, clamped 4..32) take the blocking
// path; the rest transparently use net.Conn + netpoller. Pin the
// choice with Options.NoFastPath / Options.ForceFastPath, or size
// it with SetFastPathBudget. Non-Linux platforms use the net.Conn
// path automatically.
//
// Other hot-path choices: commands are appended into a reused write
// buffer and sent in one write; the last single command line is
// cached (prepared-line cache), so repeated operations on the same
// key skip validation and building; replies are scanned in place in
// a 2 KiB read buffer (no per-reply allocation except a GET value /
// error message); *Bytes methods take []byte keys/values so callers
// building keys in a reused buffer pay no string-concat allocation.
package beat

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"time"
)

// Typed errors. Server -ERR replies come back as *ServerError.
var (
	ErrInvalidToken = errors.New("beat: token must be printable ASCII 0x21..0x7e, 1..256 bytes, no spaces")
	ErrClosed       = errors.New("beat: client closed")
	ErrProtocol     = errors.New("beat: reply did not match the protocol spec")
)

// ServerError is a -ERR reply from the server; Message is preserved.
type ServerError struct{ Message string }

func (e *ServerError) Error() string { return "beat: server error: " + e.Message }

// Options tunes Connect. Zero value = defaults (fast path on).
type Options struct {
	// Timeout applies to dial and bounds each read/write wait
	// (0 = no timeout).
	Timeout time.Duration
	// NoFastPath disables the Linux blocking-fd fast path and uses
	// net.Conn + netpoller (better for thousands of idle clients).
	// By default the choice is automatic: clients beyond
	// FastPathBudget live fast-path clients already use the
	// netpoller (see SetFastPathBudget).
	NoFastPath bool
	// ForceFastPath takes the blocking-fd fast path even when the
	// process-wide budget is exhausted. For a known-small hot set
	// that must not lose its slot to other clients; forcing
	// thousands of clients re-creates the thread-per-in-flight
	// scaling cliff the budget exists to avoid. Ignored when
	// NoFastPath or TLS is set, and off Linux.
	ForceFastPath bool
	// BusyPollMicros is the SO_BUSY_POLL budget on the fast path
	// (0 = off, the default; >0 = busy-poll that many microseconds
	// for the reply, trading CPU for latency on idle machines).
	BusyPollMicros int
	// TLS, when non-nil, dials mTLS (server started with
	// --tls-cert/--tls-key/--tls-ca): the config must carry a
	// client certificate and a RootCAs pool trusting the server
	// CA. ServerName defaults to the host part of addr. TLS
	// connections use the net.Conn path (no blocking-fd fast
	// path: the fd would carry ciphertext, not protocol lines).
	TLS *tls.Config
}

type Client struct {
	conn     net.Conn // nil on the fast path (fd owns the socket)
	fd       int      // -1 = net.Conn path
	fastSlot bool     // holds a fast-path budget slot (release on transport close)

	rbuf    [2048]byte
	lo, hi  int
	wbuf    []byte
	lineBuf []byte // only for replies longer than rbuf

	timeout    time.Duration
	deadlineAt time.Time // net.Conn path only
	closed     bool
	addr       string  // for Reconnect
	opts       Options // for Reconnect

	// Prepared-line cache: last command built per kind, reused when
	// the same kind+key+value repeats (already validated).
	cache [7]struct {
		key, value string
		line       []byte
		valid      bool
	}
	// Prepared-pipeline cache: last pipeline built, reused when the
	// same command sequence repeats.
	pipeCmds  []Cmd
	pipeBytes []byte
}

// Connect dials host:port. timeout applies to dial and bounds each
// operation's read/write wait (0 = no timeout).
func Connect(addr string, timeout time.Duration) (*Client, error) {
	return ConnectOptions(addr, Options{Timeout: timeout})
}

// ConnectOptions is Connect with tuning options.
func ConnectOptions(addr string, opts Options) (*Client, error) {
	return ConnectContext(context.Background(), addr, opts)
}

// ConnectContext is ConnectOptions bounded by ctx (dial and, for
// mTLS, the handshake). Dial failures are KindIO/KindTimeout;
// handshake failures are KindTLS.
func ConnectContext(ctx context.Context, addr string, opts Options) (*Client, error) {
	d := net.Dialer{Timeout: opts.Timeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		return nil, wrapIO(err)
	}
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	if opts.TLS != nil {
		cfg := opts.TLS.Clone()
		if cfg.ServerName == "" {
			if host, _, err := net.SplitHostPort(addr); err == nil {
				cfg.ServerName = host
			}
		}
		tconn := tls.Client(conn, cfg)
		if opts.Timeout > 0 {
			_ = tconn.SetDeadline(time.Now().Add(opts.Timeout))
		}
		if err := tconn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			if cerr := ctx.Err(); cerr != nil {
				return nil, cerr
			}
			return nil, fmt.Errorf("%w: %w", ErrTLS, err)
		}
		_ = tconn.SetDeadline(time.Time{})
		conn = tconn
	}
	c := &Client{
		conn:    conn,
		fd:      -1,
		wbuf:    make([]byte, 0, 512),
		timeout: opts.Timeout,
		addr:    addr,
		opts:    opts,
	}
	if opts.TLS == nil && !opts.NoFastPath && acquireFastSlot(opts.ForceFastPath) {
		if fd, ok := fastFd(conn, opts.Timeout, opts.BusyPollMicros); ok {
			// fastFd dup'd the socket and switched it to blocking
			// mode; the original net.Conn shares the file status
			// flags and must not be used again.
			_ = conn.Close()
			c.conn = nil
			c.fd = fd
			c.fastSlot = true
		} else {
			releaseFastSlot()
		}
	}
	return c, nil
}

// Close sends QUIT best-effort and closes the connection. Safe to
// call after an IO failure (the fd is still released) and more
// than once.
func (c *Client) Close() error {
	if !c.closed {
		c.closed = true
		c.refreshDeadline()
		_ = c.writeAll([]byte("QUIT\n"))
		_, _ = c.readLine()
	}
	return c.closeTransport()
}

// IsClosed reports whether the client is unusable (closed, or dead
// after an IO/timeout/protocol failure). Pool uses it to discard
// broken clients; callers can use it to decide on Reconnect.
func (c *Client) IsClosed() bool { return c.closed }

// FastPath reports whether this client is on the Linux blocking-fd
// transport (false = net.Conn + netpoller: budget exhausted,
// NoFastPath, TLS, or non-Linux).
func (c *Client) FastPath() bool { return c.fd >= 0 }

// closeTransport releases the fd/conn without QUIT. Idempotent.
func (c *Client) closeTransport() error {
	if c.fastSlot {
		c.fastSlot = false
		releaseFastSlot()
	}
	if c.fd >= 0 {
		fd := c.fd
		c.fd = -1
		return closeFd(fd)
	}
	if c.conn != nil {
		conn := c.conn
		c.conn = nil
		return conn.Close()
	}
	return nil
}

// interrupt unblocks a goroutine stuck in read/write (context
// cancellation): socket shutdown on the fast path, immediate
// deadline expiry on the net.Conn/TLS path. The client is dead
// afterwards; runContext marks it closed.
func (c *Client) interrupt() {
	if c.fd >= 0 {
		shutdownFd(c.fd)
		return
	}
	if c.conn != nil {
		_ = c.conn.SetDeadline(time.Now())
	}
}

func (c *Client) refreshDeadline() {
	if c.fd >= 0 || c.timeout <= 0 {
		return // fast path: SO_RCVTIMEO/SO_SNDTIMEO set at connect
	}
	now := time.Now()
	if now.Sub(c.deadlineAt) < c.timeout/2 {
		return
	}
	c.deadlineAt = now
	_ = c.conn.SetDeadline(now.Add(c.timeout))
}

func (c *Client) writeAll(b []byte) error {
	if c.fd >= 0 {
		return writeFd(c.fd, b)
	}
	_, err := c.conn.Write(b)
	return err
}

func validToken(t string) bool {
	if len(t) == 0 || len(t) > 256 {
		return false
	}
	for i := 0; i < len(t); i++ {
		if t[i] < 0x21 || t[i] > 0x7e {
			return false
		}
	}
	return true
}

func validTokenBytes(t []byte) bool {
	if len(t) == 0 || len(t) > 256 {
		return false
	}
	for _, ch := range t {
		if ch < 0x21 || ch > 0x7e {
			return false
		}
	}
	return true
}

type cmdKind byte

const (
	kindPing cmdKind = iota
	kindGet
	kindSet
	kindDel
	kindIncr
	kindAddSet
	kindHasSet
)

// Cmd is one pipelined command. Build with Ping/Get/Set/Del/Incr/AddSet/HasSet.
type Cmd struct {
	kind  cmdKind
	key   string
	value string
}

func Ping() Cmd                     { return Cmd{kind: kindPing} }
func Get(key string) Cmd            { return Cmd{kind: kindGet, key: key} }
func Set(key, value string) Cmd     { return Cmd{kind: kindSet, key: key, value: value} }
func Del(key string) Cmd            { return Cmd{kind: kindDel, key: key} }
func Incr(key string) Cmd           { return Cmd{kind: kindIncr, key: key} }
func AddSet(key, member string) Cmd { return Cmd{kind: kindAddSet, key: key, value: member} }
func HasSet(key, member string) Cmd { return Cmd{kind: kindHasSet, key: key, value: member} }

var cmdPrefix = [...]string{
	kindPing:   "PING\n",
	kindGet:    "GET ",
	kindSet:    "SET ",
	kindDel:    "DEL ",
	kindIncr:   "INCR ",
	kindAddSet: "ADDSET ",
	kindHasSet: "HASSET ",
}

func appendCmd(buf []byte, cmd Cmd) ([]byte, error) {
	switch cmd.kind {
	case kindPing:
		return append(buf, "PING\n"...), nil
	case kindGet, kindDel, kindIncr:
		if !validToken(cmd.key) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		return append(buf, '\n'), nil
	default:
		if !validToken(cmd.key) || !validToken(cmd.value) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.value...)
		return append(buf, '\n'), nil
	}
}

// Result is one command's outcome in a pipeline.
type Result struct {
	Err   error
	Found bool
	Value string
	Total int64
}

func parseReply(kind cmdKind, line []byte) Result {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	if len(line) == 0 {
		return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, string(line))}
	}
	switch line[0] {
	case '-':
		if len(line) >= 4 && string(line[:4]) == "-ERR" {
			msg := line[4:]
			if len(msg) > 0 && msg[0] == ' ' {
				msg = msg[1:]
			}
			return Result{Err: &ServerError{Message: string(msg)}}
		}
	case '+':
		if kind == kindPing && string(line) == "+PONG" {
			return Result{}
		}
		if (kind == kindSet || kind == kindAddSet) && string(line) == "+OK" {
			return Result{}
		}
	case '$':
		if kind == kindGet {
			if string(line) == "$-1" {
				return Result{Found: false}
			}
			if len(line)-1 <= 256 {
				return Result{Found: true, Value: string(line[1:])}
			}
		}
	case ':':
		switch kind {
		case kindDel, kindHasSet:
			if string(line) == ":1" {
				return Result{Found: true}
			}
			if string(line) == ":0" {
				return Result{Found: false}
			}
		case kindIncr:
			if len(line) > 1 {
				if n, ok := parseInt(line[1:]); ok {
					return Result{Total: n}
				}
			}
		}
	}
	return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, string(line))}
}

func parseInt(b []byte) (int64, bool) {
	var n int64
	neg := false
	i := 0
	if len(b) > 0 && (b[0] == '-' || b[0] == '+') {
		neg = b[0] == '-'
		i++
	}
	if i == len(b) {
		return 0, false
	}
	for ; i < len(b); i++ {
		if b[i] < '0' || b[i] > '9' {
			return 0, false
		}
		n = n*10 + int64(b[i]-'0')
	}
	if neg {
		n = -n
	}
	return n, true
}

// readLine returns one reply line without the trailing '\n'. The
// slice aliases internal buffers: valid only until the next read.
func (c *Client) readLine() ([]byte, error) {
	for {
		if i := bytes.IndexByte(c.rbuf[c.lo:c.hi], '\n'); i >= 0 {
			line := c.rbuf[c.lo : c.lo+i]
			c.lo += i + 1
			if c.lo == c.hi {
				c.lo, c.hi = 0, 0
			}
			return line, nil
		}
		if c.lo > 0 {
			// Compact the partial line to the front.
			c.hi = copy(c.rbuf[:], c.rbuf[c.lo:c.hi])
			c.lo = 0
		}
		if c.hi == len(c.rbuf) {
			// Line longer than the buffer: accumulate (rare; only
			// -ERR can approach the 8192 cap).
			return c.readLongLine()
		}
		n, err := c.read(c.rbuf[c.hi:])
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, os.ErrClosed
		}
		c.hi += n
	}
}

func (c *Client) readLongLine() ([]byte, error) {
	c.lineBuf = append(c.lineBuf[:0], c.rbuf[:c.hi]...)
	c.lo, c.hi = 0, 0
	for {
		n, err := c.read(c.rbuf[:])
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, os.ErrClosed
		}
		chunk := c.rbuf[:n]
		if i := bytes.IndexByte(chunk, '\n'); i >= 0 {
			c.lineBuf = append(c.lineBuf, chunk[:i]...)
			// Keep the remainder buffered for the next reply.
			c.lo, c.hi = 0, copy(c.rbuf[:], chunk[i+1:])
			return c.lineBuf, nil
		}
		c.lineBuf = append(c.lineBuf, chunk...)
		if len(c.lineBuf) > 8192+256 {
			return nil, ErrProtocol
		}
	}
}

func (c *Client) read(b []byte) (int, error) {
	if c.fd >= 0 {
		return readFd(c.fd, b)
	}
	return c.conn.Read(b)
}

// Pipeline sends all commands in one write and reads replies in order
// (server guarantees per-connection FIFO). Invalid token anywhere =>
// nothing is sent. On IO failure it returns results received so far
// plus the error; the connection is then unusable.
func (c *Client) Pipeline(cmds []Cmd) ([]Result, error) {
	return c.PipelineInto(cmds, make([]Result, len(cmds)))
}

// PipelineInto is Pipeline with caller-owned results storage: pass a
// reused slice (len >= len(cmds), or nil) to avoid allocating per
// batch. Returns the filled prefix of results.
func (c *Client) PipelineInto(cmds []Cmd, results []Result) ([]Result, error) {
	if c.closed {
		return nil, ErrClosed
	}
	buf := c.pipeBytes
	if !cmdsEqual(c.pipeCmds, cmds) {
		buf = c.wbuf[:0]
		var err error
		for _, cmd := range cmds {
			buf, err = appendCmd(buf, cmd)
			if err != nil {
				c.wbuf = buf
				return nil, err
			}
		}
		c.wbuf = buf
		c.pipeCmds = append(c.pipeCmds[:0], cmds...)
		c.pipeBytes = append(c.pipeBytes[:0], buf...)
		buf = c.pipeBytes
	}
	c.refreshDeadline()
	if err := c.writeAll(buf); err != nil {
		c.closed = true
		return nil, wrapIO(err)
	}
	if cap(results) < len(cmds) {
		results = make([]Result, len(cmds))
	} else {
		results = results[:len(cmds)]
	}
	for i, cmd := range cmds {
		// Inline buffer scan: most replies are already buffered.
		for {
			if j := bytes.IndexByte(c.rbuf[c.lo:c.hi], '\n'); j >= 0 {
				line := c.rbuf[c.lo : c.lo+j]
				c.lo += j + 1
				if c.lo == c.hi {
					c.lo, c.hi = 0, 0
				}
				parseReplyInto(cmd.kind, line, &results[i])
				break
			}
			line, err := c.readLine()
			if err != nil {
				c.closed = true
				return results[:i], wrapIO(err)
			}
			parseReplyInto(cmd.kind, line, &results[i])
			break
		}
	}
	return results, nil
}

// one runs a single command, using the prepared-line cache when the
// same command repeats.
func (c *Client) one(cmd Cmd) (Result, error) {
	if c.closed {
		return Result{}, ErrClosed
	}
	ent := &c.cache[cmd.kind]
	if ent.valid && ent.key == cmd.key && ent.value == cmd.value {
		c.refreshDeadline()
		if err := c.writeAll(ent.line); err != nil {
			c.closed = true
			return Result{}, wrapIO(err)
		}
	} else {
		buf, err := appendCmd(c.wbuf[:0], cmd)
		c.wbuf = buf
		if err != nil {
			return Result{}, err
		}
		ent.key, ent.value = cmd.key, cmd.value
		ent.line = append(ent.line[:0], buf...)
		ent.valid = true
		c.refreshDeadline()
		if err := c.writeAll(buf); err != nil {
			c.closed = true
			return Result{}, wrapIO(err)
		}
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return Result{}, wrapIO(err)
	}
	res := parseReply(cmd.kind, line)
	return res, res.Err
}

func (c *Client) Ping() error {
	_, err := c.one(Ping())
	return err
}

// Get returns the value and whether the key exists. Counters read as decimal.
func (c *Client) Get(key string) (string, bool, error) {
	r, err := c.one(Get(key))
	return r.Value, r.Found, err
}

// GetBytes is Get without the string copy: the value is appended to
// buf (pass buf[:0] with spare capacity to reuse it) and the extended
// slice returned. On a miss buf is returned unchanged, found=false.
func (c *Client) GetBytes(key string, buf []byte) ([]byte, bool, error) {
	return c.getBytesCmd(Get(key), buf)
}

func (c *Client) getBytesCmd(cmd Cmd, buf []byte) ([]byte, bool, error) {
	if c.closed {
		return buf, false, ErrClosed
	}
	ent := &c.cache[cmd.kind]
	if ent.valid && ent.key == cmd.key && ent.value == cmd.value {
		c.refreshDeadline()
		if err := c.writeAll(ent.line); err != nil {
			c.closed = true
			return buf, false, wrapIO(err)
		}
	} else {
		wbuf, err := appendCmd(c.wbuf[:0], cmd)
		c.wbuf = wbuf
		if err != nil {
			return buf, false, wrapIO(err)
		}
		ent.key, ent.value = cmd.key, cmd.value
		ent.line = append(ent.line[:0], wbuf...)
		ent.valid = true
		c.refreshDeadline()
		if err := c.writeAll(wbuf); err != nil {
			c.closed = true
			return buf, false, wrapIO(err)
		}
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return buf, false, wrapIO(err)
	}
	if len(line) > 0 && line[0] == '$' {
		if string(line) == "$-1" {
			return buf, false, nil
		}
		if len(line)-1 <= 256 {
			return append(buf, line[1:]...), true, nil
		}
	}
	return buf, false, parseReply(kindGet, line).Err
}

func (c *Client) Set(key, value string) error {
	_, err := c.one(Set(key, value))
	return err
}

// Del reports whether the key existed.
func (c *Client) Del(key string) (bool, error) {
	r, err := c.one(Del(key))
	return r.Found, err
}

// Incr increments the G-Counter and returns the new total.
func (c *Client) Incr(key string) (int64, error) {
	r, err := c.one(Incr(key))
	return r.Total, err
}

func (c *Client) AddSet(key, member string) error {
	_, err := c.one(AddSet(key, member))
	return err
}

func (c *Client) HasSet(key, member string) (bool, error) {
	r, err := c.one(HasSet(key, member))
	return r.Found, err
}

// []byte variants: for callers building keys/values in a reused
// buffer (no string-concat allocation). Same validation and errors.

func (c *Client) oneBytes(kind cmdKind, key, value []byte) (Result, error) {
	if c.closed {
		return Result{}, ErrClosed
	}
	if !validTokenBytes(key) || (value != nil && !validTokenBytes(value)) {
		return Result{}, ErrInvalidToken
	}
	buf := append(c.wbuf[:0], cmdPrefix[kind]...)
	buf = append(buf, key...)
	if value != nil {
		buf = append(buf, ' ')
		buf = append(buf, value...)
	}
	buf = append(buf, '\n')
	c.wbuf = buf
	c.refreshDeadline()
	if err := c.writeAll(buf); err != nil {
		c.closed = true
		return Result{}, wrapIO(err)
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return Result{}, wrapIO(err)
	}
	res := parseReply(kind, line)
	return res, res.Err
}

// GetKeyBytes is GetBytes with a []byte key.
func (c *Client) GetKeyBytes(key, buf []byte) ([]byte, bool, error) {
	if c.closed {
		return buf, false, ErrClosed
	}
	if !validTokenBytes(key) {
		return buf, false, ErrInvalidToken
	}
	wbuf := append(c.wbuf[:0], "GET "...)
	wbuf = append(wbuf, key...)
	wbuf = append(wbuf, '\n')
	c.wbuf = wbuf
	c.refreshDeadline()
	if err := c.writeAll(wbuf); err != nil {
		c.closed = true
		return buf, false, wrapIO(err)
	}
	line, err := c.readLine()
	if err != nil {
		c.closed = true
		return buf, false, wrapIO(err)
	}
	if len(line) > 0 && line[0] == '$' {
		if string(line) == "$-1" {
			return buf, false, nil
		}
		if len(line)-1 <= 256 {
			return append(buf, line[1:]...), true, nil
		}
	}
	return buf, false, parseReply(kindGet, line).Err
}

func (c *Client) SetBytes(key, value []byte) error {
	_, err := c.oneBytes(kindSet, key, value)
	return err
}

func (c *Client) DelBytes(key []byte) (bool, error) {
	r, err := c.oneBytes(kindDel, key, nil)
	return r.Found, err
}

func (c *Client) IncrBytes(key []byte) (int64, error) {
	r, err := c.oneBytes(kindIncr, key, nil)
	return r.Total, err
}

func (c *Client) AddSetBytes(key, member []byte) error {
	_, err := c.oneBytes(kindAddSet, key, member)
	return err
}

func (c *Client) HasSetBytes(key, member []byte) (bool, error) {
	r, err := c.oneBytes(kindHasSet, key, member)
	return r.Found, err
}

func cmdsEqual(a, b []Cmd) bool {
	if len(a) != len(b) || len(a) == 0 {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// parseReplyInto fills r in place (pipeline hot path: no Result
// construction/copy per reply).
func parseReplyInto(kind cmdKind, line []byte, r *Result) {
	*r = Result{}
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	if len(line) > 0 {
		switch line[0] {
		case '+':
			if kind == kindPing && string(line) == "+PONG" {
				return
			}
			if (kind == kindSet || kind == kindAddSet) && string(line) == "+OK" {
				return
			}
		case '$':
			if kind == kindGet {
				if string(line) == "$-1" {
					return
				}
				if len(line)-1 <= 256 {
					r.Found = true
					r.Value = string(line[1:])
					return
				}
			}
		case ':':
			switch kind {
			case kindDel, kindHasSet:
				if string(line) == ":1" {
					r.Found = true
					return
				}
				if string(line) == ":0" {
					return
				}
			case kindIncr:
				if len(line) > 1 {
					if n, ok := parseInt(line[1:]); ok {
						r.Total = n
						return
					}
				}
			}
		}
	}
	*r = parseReply(kind, line)
}
