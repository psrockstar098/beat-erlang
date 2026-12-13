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
// with the other SDKs. See docs/sdk.md.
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
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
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
	// FastPath is an alias for ForceFastPath.
	FastPath bool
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
	// Protocol selects wire negotiation. ProtocolAuto (0,
	// default): BEAT v2.2.1 binary HELLO first, then HELLO 2
	// framing, then v1 — first the server accepts. ProtocolV1
	// (1): line protocol only. ProtocolV2 (2): v2.2.1 with
	// HELLO 2 / v1 fallback. ProtocolHello2 (3): HELLO 2
	// framing only. ProtocolV2Only (4): v2.2.1 or error.
	// An auth token disables fallback below v2.2.1.
	Protocol Protocol
	// AuthToken is sent via AUTH after v2.2.1 HELLO. Refused
	// over plaintext unless AllowInsecureAuth.
	AuthToken         string
	AllowInsecureAuth bool
	// ClientID: stable 16-byte idempotency identity (zero =
	// generated per Client).
	ClientID   [16]byte
	ClientName string
	// FeaturesRequired bits must negotiate or Connect fails.
	FeaturesRequired uint32
	// v2.2.1 receive caps announced in HELLO (0 = defaults).
	MaxFrameBodyRecv   uint32
	MaxValueRecv       uint32
	MaxPushPayloadRecv uint32
	// OnPush receives v2.2.1 pub/sub deliveries demuxed from
	// the reply stream (same-connection Subscribe).
	OnPush func(Push)
	// OnReconnect runs after Reconnect renegotiates and
	// resubscribes. Never replays writes.
	OnReconnect func(c *Client) error
}

type Client struct {
	conn     net.Conn // nil on the fast path (fd owns the socket)
	fd       int      // -1 = net.Conn path
	fastSlot bool     // holds a fast-path budget slot (release on transport close)

	rbuf    [2048]byte
	lo, hi  int
	wbuf    []byte
	lineBuf []byte // only for replies longer than rbuf

	timeout     time.Duration
	deadlineAt  time.Time // net.Conn path only
	deadlineOps uint32    // refreshDeadline amortization counter
	closed      bool
	v2          bool // HELLO 2 negotiated
	wire        wireKind
	hello       *HelloInfo // v2.2.1 session, nil otherwise
	clientID    [16]byte
	inBuf       []byte
	inLo, inHi  int
	subBuf      []byte
	pushCh      chan Push
	pushQueue   []Push
	pushDropped int64
	subs        []sub
	// Prepared-frame cache (v2.2.1): last command per kind, reused
	// when the same kind+key+value repeats (already validated).
	cache221 [kindCount]struct {
		cmd   Cmd
		frame []byte
		valid bool
	}
	// Prepared-pipeline cache (v2.2.1): last sequence per shape.
	pipe221Cmds   []Cmd
	pipe221Frame  []byte
	batch221Cmds  []Cmd
	batch221Frame []byte
	// Borrowed-result arena + reply scratch (reused, never retained
	// by owned results).
	pending  []pendingVal
	nonQuiet []int
	// noCompact: borrowed results alias inBuf; readMoreV2 must
	// rotate to a fresh buffer instead of compacting over them.
	noCompact bool
	addr      string  // for Reconnect
	opts      Options // for Reconnect

	// Prepared-line cache: last command built per kind, reused when
	// the same kind+key+value repeats (already validated).
	cache [kindCount]struct {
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
	c := &Client{
		fd:       -1,
		wbuf:     make([]byte, 0, 512),
		inBuf:    make([]byte, 8192),
		timeout:  opts.Timeout,
		addr:     addr,
		opts:     opts,
		clientID: opts.ClientID,
	}
	dial := func() error {
		_ = c.closeTransport()
		c.inLo, c.inHi = 0, 0
		c.lo, c.hi = 0, 0
		c.v2 = false
		c.wire = wireV1
		c.hello = nil
		d := net.Dialer{Timeout: opts.Timeout}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			if cerr := ctx.Err(); cerr != nil {
				return cerr
			}
			return wrapIO(err)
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
					return cerr
				}
				return fmt.Errorf("%w: %w", ErrTLS, err)
			}
			_ = tconn.SetDeadline(time.Time{})
			conn = tconn
		}
		c.conn = conn
		c.fd = -1
		c.deadlineAt = time.Time{}
		if opts.TLS == nil && !opts.NoFastPath && acquireFastSlot(opts.ForceFastPath || opts.FastPath) {
			if fd, ok := fastFd(conn, opts.Timeout, opts.BusyPollMicros); ok {
				_ = conn.Close()
				c.conn = nil
				c.fd = fd
				c.fastSlot = true
			} else {
				releaseFastSlot()
			}
		}
		return nil
	}
	if err := dial(); err != nil {
		return nil, err
	}
	if err := c.negotiate(ctx, dial); err != nil {
		_ = c.closeTransport()
		return nil, err
	}
	return c, nil
}

// hello2Handshake performs the HELLO 2 upgrade on the current
// transport (interim binary framing, docs/protocol.md).
func (c *Client) hello2Handshake() error {
	restore := c.setProbeDeadline(c.probeTimeout())
	defer restore()
	if err := c.writeAll([]byte("HELLO 2\n")); err != nil {
		return wrapIO(err)
	}
	line, err := c.readLine()
	if err != nil {
		return wrapIO(err)
	}
	if string(line) != "+HELLO 2" {
		if res := parseReply(kindPing, line); res.Err != nil {
			return res.Err
		}
		return ErrProtocol
	}
	c.v2 = true
	c.wire = wireHello2
	return nil
}

// Close sends QUIT best-effort and closes the connection. Safe to
// call after an IO failure (the fd is still released) and more
// than once.
func (c *Client) Close() error {
	if !c.closed {
		c.closed = true
		c.refreshDeadline()
		if c.wire == wireV221 {
			restore := c.setProbeDeadline(2 * time.Second)
			_ = c.writeAll(appendFrame(nil, opQuit, 0, nil, nil, 0, false, nil))
			_, _ = c.readReplyV221()
			restore()
		} else if c.v2 {
			// Framed QUIT, no reply.
			_ = c.writeAll([]byte{0, 0, 0, 10, 1, 0, 0, 0, 4, 'Q', 'U', 'I', 'T'})
		} else {
			_ = c.writeAll([]byte("QUIT\n"))
			_, _ = c.readLine()
		}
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
	// Amortize time.Now(): the deadline only needs refreshing
	// every timeout/2, so checking the clock every 64 ops is
	// plenty for timeouts >= 100ms (hot netpoller path).
	c.deadlineOps++
	if c.timeout >= 100*time.Millisecond && c.deadlineOps&63 != 0 {
		return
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
	kindDelSet
	kindCard
	kindMembers
	kindExpire
	kindTTL
	kindIncrBy
	kindDecr
	kindPublish
	kindHSet
	kindHGet
	kindHDel
	kindHGetAll
	kindHLen
	kindHIncrBy
	kindChannels
	kindDecrBy
	kindSetCtr
	kindSetEx
	kindAddSetEx
	kindSubscribe
	kindPSubscribe
	kindUnsubscribe
	kindStats
	kindAuth
	kindQuit
	kindCancel
	kindScan
	kindMGet
	kindMSet
	kindCount
)

// Cmd is one pipelined command. Build with Ping/Get/Set/Del/Incr/AddSet/HasSet.
type Cmd struct {
	kind   cmdKind
	key    string
	value  string
	field  string // hash field / channels pattern
	num    int64  // expire seconds / incrby+hincrby delta
	raw    string // binary value (hasRaw), HELLO 2 / v2.2.1
	hasRaw bool
	// v2.2.1 extensions:
	ttlMs  int64
	cursor uint64
	count  uint32
	keys   []string
	pairs  []Pair
	opts   OpOptions
}

// Pair is one MSET key/value.
type Pair struct{ Key, Value string }

func Ping() Cmd                     { return Cmd{kind: kindPing} }
func Get(key string) Cmd            { return Cmd{kind: kindGet, key: key} }
func Set(key, value string) Cmd     { return Cmd{kind: kindSet, key: key, value: value} }
func Del(key string) Cmd            { return Cmd{kind: kindDel, key: key} }
func Incr(key string) Cmd           { return Cmd{kind: kindIncr, key: key} }
func AddSet(key, member string) Cmd { return Cmd{kind: kindAddSet, key: key, value: member} }
func HasSet(key, member string) Cmd { return Cmd{kind: kindHasSet, key: key, value: member} }
func DelSet(key, member string) Cmd { return Cmd{kind: kindDelSet, key: key, value: member} }
func Card(key string) Cmd           { return Cmd{kind: kindCard, key: key} }
func Members(key string) Cmd        { return Cmd{kind: kindMembers, key: key} }
func Expire(key string, seconds int64) Cmd {
	return Cmd{kind: kindExpire, key: key, num: seconds}
}
func TTL(key string) Cmd { return Cmd{kind: kindTTL, key: key} }
func IncrBy(key string, delta int64) Cmd {
	return Cmd{kind: kindIncrBy, key: key, num: delta}
}
func Decr(key string) Cmd { return Cmd{kind: kindDecr, key: key} }
func Publish(channel, message string) Cmd {
	return Cmd{kind: kindPublish, key: channel, value: message}
}

// PublishBytes is Publish with a binary message (Protocol 2).
func PublishBytes(channel string, message []byte) Cmd {
	return Cmd{kind: kindPublish, key: channel, raw: string(message), hasRaw: true}
}
func HSet(key, field, value string) Cmd {
	return Cmd{kind: kindHSet, key: key, field: field, value: value}
}

// HSetBytes is HSet with a binary value (Protocol 2).
func HSetBytes(key, field string, value []byte) Cmd {
	return Cmd{kind: kindHSet, key: key, field: field, raw: string(value), hasRaw: true}
}
func HGet(key, field string) Cmd { return Cmd{kind: kindHGet, key: key, field: field} }
func HDel(key, field string) Cmd { return Cmd{kind: kindHDel, key: key, field: field} }
func HGetAll(key string) Cmd     { return Cmd{kind: kindHGetAll, key: key} }
func HLen(key string) Cmd        { return Cmd{kind: kindHLen, key: key} }
func HIncrBy(key, field string, delta int64) Cmd {
	return Cmd{kind: kindHIncrBy, key: key, field: field, num: delta}
}

// Channels lists channels with exact subscribers; pattern ""
// means no filter.
func Channels(pattern string) Cmd { return Cmd{kind: kindChannels, field: pattern} }
func PingPayload(p []byte) Cmd {
	return Cmd{kind: kindPing, raw: string(p), hasRaw: true}
}
func DecrBy(key string, delta int64) Cmd {
	return Cmd{kind: kindDecrBy, key: key, num: delta}
}
func SetCtr(key string, value int64) Cmd {
	return Cmd{kind: kindSetCtr, key: key, num: value}
}
func MembersPage(key string, cursor uint64, count uint32) Cmd {
	return Cmd{kind: kindMembers, key: key, cursor: cursor, count: count}
}
func ExpireMs(key string, ttlMs int64) Cmd {
	return Cmd{kind: kindExpire, key: key, ttlMs: ttlMs}
}
func SetEx(key, value string, ttlMs int64) Cmd {
	return Cmd{kind: kindSetEx, key: key, value: value, ttlMs: ttlMs}
}
func AddSetEx(key, member string, ttlMs int64) Cmd {
	return Cmd{kind: kindAddSetEx, key: key, value: member, ttlMs: ttlMs}
}
func SubscribeCmd(channel string) Cmd { return Cmd{kind: kindSubscribe, key: channel} }
func PSubscribeCmd(pattern string) Cmd {
	return Cmd{kind: kindPSubscribe, key: pattern}
}
func UnsubscribeCmd(channel string) Cmd {
	return Cmd{kind: kindUnsubscribe, key: channel}
}
func Stats() Cmd           { return Cmd{kind: kindStats} }
func Cancel(id uint32) Cmd { return Cmd{kind: kindCancel, num: int64(id)} }
func Scan(prefix string, cursor uint64, count uint32) Cmd {
	return Cmd{kind: kindScan, key: prefix, cursor: cursor, count: count}
}
func MGet(keys ...string) Cmd { return Cmd{kind: kindMGet, keys: keys} }
func MSet(pairs ...Pair) Cmd  { return Cmd{kind: kindMSet, pairs: pairs} }

var cmdPrefix = [kindCount]string{
	kindPing:     "PING\n",
	kindGet:      "GET ",
	kindSet:      "SET ",
	kindDel:      "DEL ",
	kindIncr:     "INCR ",
	kindAddSet:   "ADDSET ",
	kindHasSet:   "HASSET ",
	kindDelSet:   "DELSET ",
	kindCard:     "CARD ",
	kindMembers:  "MEMBERS ",
	kindExpire:   "EXPIRE ",
	kindTTL:      "TTL ",
	kindIncrBy:   "INCRBY ",
	kindDecr:     "DECR ",
	kindPublish:  "PUBLISH ",
	kindHSet:     "HSET ",
	kindHGet:     "HGET ",
	kindHDel:     "HDEL ",
	kindHGetAll:  "HGETALL ",
	kindHLen:     "HLEN ",
	kindHIncrBy:  "HINCRBY ",
	kindChannels: "CHANNELS",
}

// cmdVerb is the bare verb for frame encoding.
var cmdVerb = [kindCount]string{
	kindPing: "PING", kindGet: "GET", kindSet: "SET", kindDel: "DEL",
	kindIncr: "INCR", kindAddSet: "ADDSET", kindHasSet: "HASSET",
	kindDelSet: "DELSET", kindCard: "CARD", kindMembers: "MEMBERS",
	kindExpire: "EXPIRE", kindTTL: "TTL", kindIncrBy: "INCRBY",
	kindDecr: "DECR", kindPublish: "PUBLISH", kindHSet: "HSET",
	kindHGet: "HGET", kindHDel: "HDEL", kindHGetAll: "HGETALL",
	kindHLen: "HLEN", kindHIncrBy: "HINCRBY", kindChannels: "CHANNELS",
}

// validValue is the v1 value/message rule: printable ASCII
// (space excluded, it is the separator), 1..4096 bytes.
func validValue(v string) bool {
	if len(v) == 0 || len(v) > 4096 {
		return false
	}
	for i := 0; i < len(v); i++ {
		if v[i] < 0x21 || v[i] > 0x7e {
			return false
		}
	}
	return true
}

func appendCmd(buf []byte, cmd Cmd) ([]byte, error) {
	if cmd.kind >= kindDecrBy || cmd.opts.Quiet ||
		cmd.opts.Durability != DurabilityServerDefault ||
		cmd.opts.Deadline > 0 || len(cmd.opts.IdempotencyKey) > 0 {
		return buf, &Error{State: NotExecuted,
			Message: "operation requires protocol v2.2.1",
			cause:   ErrUnsupported, kind: KindProtocol}
	}
	if cmd.hasRaw {
		return buf, ErrInvalidToken // binary values need Protocol 2
	}
	switch cmd.kind {
	case kindPing:
		return append(buf, "PING\n"...), nil
	case kindChannels:
		if cmd.field == "" {
			return append(buf, "CHANNELS\n"...), nil
		}
		if !validToken(cmd.field) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, "CHANNELS "...)
		buf = append(buf, cmd.field...)
		return append(buf, '\n'), nil
	case kindGet, kindDel, kindIncr, kindCard, kindMembers, kindTTL,
		kindDecr, kindHGetAll, kindHLen:
		if !validToken(cmd.key) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		return append(buf, '\n'), nil
	case kindExpire, kindIncrBy:
		if !validToken(cmd.key) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = strconv.AppendInt(buf, cmd.num, 10)
		return append(buf, '\n'), nil
	case kindHGet, kindHDel:
		if !validToken(cmd.key) || !validToken(cmd.field) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.field...)
		return append(buf, '\n'), nil
	case kindHIncrBy:
		if !validToken(cmd.key) || !validToken(cmd.field) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.field...)
		buf = append(buf, ' ')
		buf = strconv.AppendInt(buf, cmd.num, 10)
		return append(buf, '\n'), nil
	case kindHSet:
		if !validToken(cmd.key) || !validToken(cmd.field) ||
			!validValue(cmd.value) {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.field...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.value...)
		return append(buf, '\n'), nil
	default: // two-token kinds; SET/PUBLISH value budget is 4096
		valueOK := validToken(cmd.value)
		if cmd.kind == kindSet || cmd.kind == kindPublish {
			valueOK = validValue(cmd.value)
		}
		if !validToken(cmd.key) || !valueOK {
			return buf, ErrInvalidToken
		}
		buf = append(buf, cmdPrefix[cmd.kind]...)
		buf = append(buf, cmd.key...)
		buf = append(buf, ' ')
		buf = append(buf, cmd.value...)
		return append(buf, '\n'), nil
	}
}

// appendFrameCmd encodes one HELLO 2 request frame. Binary
// values (hasRaw) up to 1 MiB; string values are sent as-is
// (UTF-8 bytes) up to 1 MiB; tokens stay printable 1..256.
func appendFrameCmd(buf []byte, cmd Cmd) ([]byte, error) {
	if cmd.kind >= kindDecrBy || cmd.opts.Quiet ||
		cmd.opts.Durability != DurabilityServerDefault ||
		cmd.opts.Deadline > 0 || len(cmd.opts.IdempotencyKey) > 0 {
		return buf, &Error{State: NotExecuted,
			Message: "operation requires protocol v2.2.1",
			cause:   ErrUnsupported, kind: KindProtocol}
	}
	args := make([]string, 0, 4)
	args = append(args, cmdVerb[cmd.kind])
	token := func(t string) error {
		if !validToken(t) {
			return ErrInvalidToken
		}
		args = append(args, t)
		return nil
	}
	value := func() error {
		v := cmd.value
		if cmd.hasRaw {
			v = cmd.raw
		}
		if len(v) > 1048576 {
			return ErrInvalidToken
		}
		args = append(args, v)
		return nil
	}
	var err error
	switch cmd.kind {
	case kindPing:
	case kindChannels:
		if cmd.field != "" {
			err = token(cmd.field)
		}
	case kindGet, kindDel, kindIncr, kindCard, kindMembers, kindTTL,
		kindDecr, kindHGetAll, kindHLen:
		err = token(cmd.key)
	case kindExpire, kindIncrBy:
		if err = token(cmd.key); err == nil {
			args = append(args, strconv.FormatInt(cmd.num, 10))
		}
	case kindHGet, kindHDel:
		if err = token(cmd.key); err == nil {
			err = token(cmd.field)
		}
	case kindHIncrBy:
		if err = token(cmd.key); err == nil {
			if err = token(cmd.field); err == nil {
				args = append(args, strconv.FormatInt(cmd.num, 10))
			}
		}
	case kindHSet:
		if err = token(cmd.key); err == nil {
			if err = token(cmd.field); err == nil {
				err = value()
			}
		}
	case kindSet, kindPublish:
		if err = token(cmd.key); err == nil {
			err = value()
		}
	default:
		if err = token(cmd.key); err == nil {
			err = token(cmd.value)
		}
	}
	if err != nil {
		return buf, err
	}
	payloadLen := 1
	for _, a := range args {
		payloadLen += 4 + len(a)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(payloadLen))
	buf = append(buf, hdr[:]...)
	buf = append(buf, byte(len(args)))
	for _, a := range args {
		binary.BigEndian.PutUint32(hdr[:], uint32(len(a)))
		buf = append(buf, hdr[:]...)
		buf = append(buf, a...)
	}
	return buf, nil
}

func (c *Client) appendWire(buf []byte, cmd Cmd) ([]byte, error) {
	if c.v2 {
		return appendFrameCmd(buf, cmd)
	}
	return appendCmd(buf, cmd)
}

// Result is one command's outcome in a pipeline.
type Result struct {
	Err   error
	Found bool
	Value string
	Total int64
	// Items is an array reply (MEMBERS/HGETALL flat pairs/
	// CHANNELS). Bytes is a binary bulk reply (Protocol 2
	// GET/HGET; Value mirrors it as a string).
	Items []string
	Bytes []byte
	// v2.2.1 extensions:
	Bool               bool
	Array              []Value
	Map                map[string]Value
	Cursor             uint64
	DurabilityAchieved int // 0-3, -1 = not reported
	Deduped            bool
}

// truncateLine caps reply bytes echoed in protocol errors
// (a 4096-byte value must not leak whole into logs).
func truncateLine(line []byte) string {
	if len(line) > 32 {
		return string(line[:32]) + "..."
	}
	return string(line)
}

func parseReply(kind cmdKind, line []byte) Result {
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	if len(line) == 0 {
		return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, truncateLine(line))}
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
		if kind == kindGet || kind == kindHGet {
			if string(line) == "$-1" {
				return Result{Found: false}
			}
			if len(line)-1 <= 4096 {
				return Result{Found: true, Value: string(line[1:])}
			}
		}
	case ':':
		if len(line) > 1 {
			if n, ok := parseInt(line[1:]); ok {
				return Result{Found: n != 0, Total: n}
			}
		}
	}
	return Result{Err: fmt.Errorf("%w: %q", ErrProtocol, truncateLine(line))}
}

// parseFrameReply parses one HELLO 2 reply payload.
func parseFrameReply(kind cmdKind, payload []byte) Result {
	if len(payload) == 0 {
		return Result{Err: ErrProtocol}
	}
	body := payload[1:]
	switch payload[0] {
	case '+':
		if kind == kindPing && string(body) == "PONG" {
			return Result{}
		}
		if (kind == kindSet || kind == kindAddSet) && string(body) == "OK" {
			return Result{}
		}
		return Result{Value: string(body)}
	case '-':
		msg := string(body)
		if len(msg) >= 4 && msg[:4] == "ERR " {
			msg = msg[4:]
		}
		return Result{Err: &ServerError{Message: msg}}
	case ':':
		if len(body) != 8 {
			return Result{Err: ErrProtocol}
		}
		n := int64(binary.BigEndian.Uint64(body))
		return Result{Found: n != 0, Total: n}
	case '$':
		if len(body) < 4 {
			return Result{Err: ErrProtocol}
		}
		ln := binary.BigEndian.Uint32(body)
		if ln == 0xFFFFFFFF {
			return Result{Found: false}
		}
		if int(ln) != len(body)-4 {
			return Result{Err: ErrProtocol}
		}
		b := append([]byte(nil), body[4:]...)
		return Result{Found: true, Value: string(b), Bytes: b}
	case '*':
		if len(body) < 4 {
			return Result{Err: ErrProtocol}
		}
		n := binary.BigEndian.Uint32(body)
		items := make([]string, 0, n)
		off := 4
		for i := uint32(0); i < n; i++ {
			if off+4 > len(body) {
				return Result{Err: ErrProtocol}
			}
			ln := int(binary.BigEndian.Uint32(body[off:]))
			off += 4
			if off+ln > len(body) {
				return Result{Err: ErrProtocol}
			}
			items = append(items, string(body[off:off+ln]))
			off += ln
		}
		if off != len(body) {
			return Result{Err: ErrProtocol}
		}
		return Result{Items: items}
	}
	return Result{Err: ErrProtocol}
}

// readFull fills b exactly from the buffered stream + socket.
func (c *Client) readFull(b []byte) error {
	for len(b) > 0 {
		if c.lo < c.hi {
			n := copy(b, c.rbuf[c.lo:c.hi])
			c.lo += n
			if c.lo == c.hi {
				c.lo, c.hi = 0, 0
			}
			b = b[n:]
			continue
		}
		n, err := c.read(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return os.ErrClosed
		}
		b = b[n:]
	}
	return nil
}

// readReply reads one complete reply: a v2 frame, or a v1
// line plus any *n array item lines.
func (c *Client) readReply(kind cmdKind) (Result, error) {
	if c.v2 {
		var hdr [4]byte
		if err := c.readFull(hdr[:]); err != nil {
			return Result{}, err
		}
		ln := binary.BigEndian.Uint32(hdr[:])
		if ln == 0 || ln > 268435456 {
			return Result{}, ErrProtocol
		}
		payload := make([]byte, ln)
		if err := c.readFull(payload); err != nil {
			return Result{}, err
		}
		res := parseFrameReply(kind, payload)
		return res, res.Err
	}
	line, err := c.readLine()
	if err != nil {
		return Result{}, err
	}
	if len(line) > 0 && line[0] == '*' {
		n, ok := parseInt(line[1:])
		if !ok || n < 0 || n > 1<<24 {
			return Result{Err: ErrProtocol}, ErrProtocol
		}
		items := make([]string, 0, n)
		for i := int64(0); i < n; i++ {
			item, err := c.readLine()
			if err != nil {
				return Result{}, err
			}
			if len(item) == 0 || item[0] != '$' {
				return Result{Err: ErrProtocol}, ErrProtocol
			}
			items = append(items, string(item[1:]))
		}
		return Result{Items: items}, nil
	}
	res := parseReply(kind, line)
	return res, res.Err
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
	if c.wire == wireV221 {
		return c.execV2Into(cmds, results, false)
	}
	buf := c.pipeBytes
	if !cmdsEqual(c.pipeCmds, cmds) {
		buf = c.wbuf[:0]
		var err error
		for _, cmd := range cmds {
			buf, err = c.appendWire(buf, cmd)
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
		res, err := c.readReply(cmd.kind)
		if err != nil && res.Err == nil {
			c.closed = true
			return results[:i], wrapIO(err)
		}
		results[i] = res
	}
	return results, nil
}

// one runs a single command, using the prepared-line cache when the
// same command repeats.
func (c *Client) one(cmd Cmd) (Result, error) {
	if c.closed {
		return Result{}, ErrClosed
	}
	if c.wire == wireV221 {
		// Prepared-frame cache: repeated same command reuses the
		// encoded frame (already validated).
		ent := &c.cache221[cmd.kind]
		if ent.valid && !cmd.opts.Quiet && cmdEqual(ent.cmd, cmd) {
			c.refreshDeadline()
			if err := c.writeAll(ent.frame); err != nil {
				c.closed = true
				return Result{}, clientErr(Kind(err), MaybeCommitted, "write failed", wrapIO(err))
			}
			f, err := c.readReplyV221()
			if err != nil {
				c.closed = true
				return Result{}, clientErr(Kind(err), MaybeCommitted, "read failed", wrapIO(err))
			}
			var r Result
			resultFromFrame(cmd, f, &r)
			return r, r.Err
		}
		var cmds [1]Cmd
		var res [1]Result
		cmds[0] = cmd
		out, err := c.execV2Into(cmds[:], res[:], false)
		if err != nil {
			return Result{}, err
		}
		if !cmd.opts.Quiet {
			ent.cmd = cmd
			ent.frame = append(ent.frame[:0], c.wbuf...)
			ent.valid = true
		}
		return out[0], out[0].Err
	}
	simple := !c.v2 && cmd.field == "" && !cmd.hasRaw && cmd.num == 0
	ent := &c.cache[cmd.kind]
	if simple && ent.valid && ent.key == cmd.key && ent.value == cmd.value {
		c.refreshDeadline()
		if err := c.writeAll(ent.line); err != nil {
			c.closed = true
			return Result{}, wrapIO(err)
		}
	} else {
		buf, err := c.appendWire(c.wbuf[:0], cmd)
		c.wbuf = buf
		if err != nil {
			return Result{}, err
		}
		if simple {
			ent.key, ent.value = cmd.key, cmd.value
			ent.line = append(ent.line[:0], buf...)
			ent.valid = true
		}
		c.refreshDeadline()
		if err := c.writeAll(buf); err != nil {
			c.closed = true
			return Result{}, wrapIO(err)
		}
	}
	res, err := c.readReply(cmd.kind)
	if err != nil && res.Err == nil {
		c.closed = true
		return Result{}, wrapIO(err)
	}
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
	if c.wire == wireV221 {
		r, err := c.one(cmd)
		if err != nil || !r.Found {
			return buf, r.Found, err
		}
		return append(buf, r.Bytes...), true, nil
	}
	r, err := c.one(cmd)
	if err != nil {
		return buf, false, err
	}
	if !r.Found {
		return buf, false, nil
	}
	if r.Bytes != nil {
		return append(buf, r.Bytes...), true, nil
	}
	return append(buf, r.Value...), true, nil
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

// DelSet reports whether the member was present and removed.
func (c *Client) DelSet(key, member string) (bool, error) {
	r, err := c.one(DelSet(key, member))
	return r.Found, err
}

func (c *Client) Card(key string) (int64, error) {
	r, err := c.one(Card(key))
	return r.Total, err
}

func (c *Client) Members(key string) ([]string, error) {
	r, err := c.one(Members(key))
	return r.Items, err
}

// MembersPage pages a set on v2.2.1 (cursor 0 first, then
// Result.Cursor until 0). count is a maximum page size.
func (c *Client) MembersPage(key string, cursor uint64, count uint32) (Result, error) {
	return c.one(MembersPage(key, cursor, count))
}

// Expire reports whether the key existed.
func (c *Client) Expire(key string, seconds int64) (bool, error) {
	r, err := c.one(Expire(key, seconds))
	if c.wire == wireV221 {
		return r.Bool, err
	}
	return r.Found, err
}

// ExpireMs sets a millisecond TTL (v2.2.1; rounds up to seconds
// on v1/HELLO 2).
func (c *Client) ExpireMs(key string, ttlMs int64) (bool, error) {
	if c.wire != wireV221 {
		return c.Expire(key, (ttlMs+999)/1000)
	}
	r, err := c.one(ExpireMs(key, ttlMs))
	return r.Bool, err
}

func (c *Client) TTL(key string) (int64, error) {
	r, err := c.one(TTL(key))
	if err != nil {
		return 0, err
	}
	if c.wire == wireV221 && r.Total >= 0 {
		return r.Total / 1000, nil
	}
	return r.Total, nil
}

// TTLms returns remaining TTL in milliseconds; -1 = no expiry,
// -2 = no such key.
func (c *Client) TTLms(key string) (int64, error) {
	r, err := c.one(TTL(key))
	if err != nil {
		return 0, err
	}
	if c.wire == wireV221 || r.Total < 0 {
		return r.Total, nil
	}
	return r.Total * 1000, nil
}

func (c *Client) IncrBy(key string, delta int64) (int64, error) {
	r, err := c.one(IncrBy(key, delta))
	return r.Total, err
}

func (c *Client) Decr(key string) (int64, error) {
	r, err := c.one(Decr(key))
	return r.Total, err
}

// Publish returns the LOCAL receiver count (cross-node
// delivery is at-most-once and not counted).
func (c *Client) Publish(channel, message string) (int64, error) {
	r, err := c.one(Publish(channel, message))
	return r.Total, err
}

// HSet reports whether the field is new. On Protocol 2 the
// server replies OK with no is-new bit, so this is always true
// on success; the distinction exists only on Protocol 1.
func (c *Client) HSet(key, field, value string) (bool, error) {
	r, err := c.one(HSet(key, field, value))
	return r.Found, err
}

// HGet returns the field value (binary-safe with Protocol 2
// via Result.Bytes / HGetBytes) and whether it exists.
func (c *Client) HGet(key, field string) (string, bool, error) {
	r, err := c.one(HGet(key, field))
	return r.Value, r.Found, err
}

func (c *Client) HGetBytes(key, field string, buf []byte) ([]byte, bool, error) {
	return c.getBytesCmd(HGet(key, field), buf)
}

// HDel reports whether the field was present and removed.
func (c *Client) HDel(key, field string) (bool, error) {
	r, err := c.one(HDel(key, field))
	return r.Found, err
}

// HGetAll returns the whole hash as a map (empty when absent).
func (c *Client) HGetAll(key string) (map[string]string, error) {
	r, err := c.one(HGetAll(key))
	if err != nil {
		return nil, err
	}
	if r.Map != nil {
		out := make(map[string]string, len(r.Map))
		for k, v := range r.Map {
			out[k] = string(v.Bytes)
		}
		return out, nil
	}
	out := make(map[string]string, len(r.Items)/2)
	for i := 0; i+1 < len(r.Items); i += 2 {
		out[r.Items[i]] = r.Items[i+1]
	}
	return out, nil
}

func (c *Client) HLen(key string) (int64, error) {
	r, err := c.one(HLen(key))
	return r.Total, err
}

// HIncrBy returns the exact new field value.
func (c *Client) HIncrBy(key, field string, delta int64) (int64, error) {
	r, err := c.one(HIncrBy(key, field, delta))
	return r.Total, err
}

// Channels lists sorted channels with exact subscribers;
// pattern "" means no filter.
func (c *Client) Channels(pattern string) ([]string, error) {
	r, err := c.one(Channels(pattern))
	return r.Items, err
}

// []byte variants: for callers building keys/values in a reused
// buffer (no string-concat allocation). Same validation and errors.

func (c *Client) oneBytes(kind cmdKind, key, value []byte) (Result, error) {
	if c.wire == wireV221 {
		cmd := Cmd{kind: kind, key: string(key)}
		if value != nil {
			if kind == kindSet {
				cmd.raw, cmd.hasRaw = string(value), true
			} else {
				cmd.value = string(value)
			}
		}
		return c.one(cmd)
	}
	if c.v2 {
		// Binary value for SET; token value otherwise.
		cmd := Cmd{kind: kind, key: string(key)}
		if value != nil {
			if kind == kindSet {
				cmd.raw, cmd.hasRaw = string(value), true
			} else {
				cmd.value = string(value)
			}
		}
		return c.one(cmd)
	}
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
	res, err := c.readReply(kind)
	if err != nil && res.Err == nil {
		c.closed = true
		return Result{}, wrapIO(err)
	}
	return res, res.Err
}

// GetKeyBytes is GetBytes with a []byte key.
func (c *Client) GetKeyBytes(key, buf []byte) ([]byte, bool, error) {
	if c.wire == wireV221 {
		return c.getBytesCmd(Get(string(key)), buf)
	}
	if !validTokenBytes(key) {
		return buf, false, ErrInvalidToken
	}
	return c.getBytesCmd(Get(string(key)), buf)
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
		if !cmdEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

// parseReplyInto fills r in place (kept for compatibility;
// the pipeline reads complete replies via readReply).
func parseReplyInto(kind cmdKind, line []byte, r *Result) {
	*r = parseReply(kind, line)
}

func cmdEqual(a, b Cmd) bool {
	if a.kind != b.kind || a.key != b.key || a.value != b.value ||
		a.field != b.field || a.num != b.num || a.raw != b.raw ||
		a.hasRaw != b.hasRaw || a.ttlMs != b.ttlMs ||
		a.cursor != b.cursor || a.count != b.count ||
		a.opts.Durability != b.opts.Durability || a.opts.Quiet != b.opts.Quiet ||
		a.opts.Deadline != b.opts.Deadline ||
		len(a.keys) != len(b.keys) || len(a.pairs) != len(b.pairs) ||
		len(a.opts.IdempotencyKey) != len(b.opts.IdempotencyKey) ||
		len(a.opts.TraceID) != len(b.opts.TraceID) {
		return false
	}
	if len(a.opts.IdempotencyKey) > 0 && !bytes.Equal(a.opts.IdempotencyKey, b.opts.IdempotencyKey) {
		return false
	}
	if len(a.opts.TraceID) > 0 && !bytes.Equal(a.opts.TraceID, b.opts.TraceID) {
		return false
	}
	for i := range a.keys {
		if a.keys[i] != b.keys[i] {
			return false
		}
	}
	for i := range a.pairs {
		if a.pairs[i] != b.pairs[i] {
			return false
		}
	}
	return true
}
