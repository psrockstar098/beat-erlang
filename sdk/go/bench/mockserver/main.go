// Command mockserver is a spec-faithful BEAT v2.2.1 test double plus
// v1 line protocol, for SDK tests and benches in this repo (Go, Zig).
// It is NOT the production server: in-memory only, no WAL/gossip,
// MEMBERS/SCAN cursors are offsets, durability is acknowledged
// without fsync. Wire behavior follows beat-protocol-design.md
// v2.2.1: 8-byte header, HAS_ID/HAS_EXT, QUIET/BATCH/PUSH, HELLO
// 40/50B fixed parts, directional limits, structured errors.
//
// Usage: mockserver -addr 127.0.0.1:16555 [-v1only] [-texthello]
//
//	[-auth token] [-tls-cert f -tls-key f -tls-ca f]
package main

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxKey   = 1024
	maxValue = 1024 * 1024
	maxFrame = 16 * 1024 * 1024
	maxPush  = 256 * 1024
	maxBatch = 10000
	epoch    = 0xB2EA7
	features = 0x3FF
)

var (
	flagAddr      = flag.String("addr", "127.0.0.1:16555", "listen address")
	flagV1Only    = flag.Bool("v1only", false, "reject v2 (test fallback)")
	flagTextHello = flag.Bool("texthello", false, "only accept HELLO via text entry")
	flagAuth      = flag.String("auth", "", "require this AUTH token")
	flagTLSCert   = flag.String("tls-cert", "", "TLS server cert")
	flagTLSKey    = flag.String("tls-key", "", "TLS server key")
	flagTLSCA     = flag.String("tls-ca", "", "CA for client certs (mTLS)")
	opsTotal      atomic.Int64
	connsTotal    atomic.Int64
	startTime     = time.Now()
)

type entry struct {
	kind    byte // 's' string/counter, 't' set, 'h' hash
	str     string
	counter int64
	isCtr   bool
	set     map[string]bool
	hash    map[string]string
	expire  time.Time
}

type shard struct {
	mu sync.Mutex
	m  map[string]*entry
}

type store struct{ shards [128]shard }

func (s *store) shardFor(key string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &s.shards[h.Sum32()%128]
}

func (e *entry) expired() bool {
	return !e.expire.IsZero() && time.Now().After(e.expire)
}

// get returns live entry or nil. Caller holds shard lock.
func (sh *shard) get(key string) *entry {
	e := sh.m[key]
	if e != nil && e.expired() {
		delete(sh.m, key)
		return nil
	}
	return e
}

type subscriber struct {
	conn    *conn
	pattern string // "" = exact
}

type pubsub struct {
	mu   sync.Mutex
	subs map[string]map[*conn]bool // channel -> conns (exact)
	pats map[string]map[*conn]bool // pattern -> conns
	seq  map[string]uint64
}

var (
	st = &store{}
	ps = &pubsub{subs: map[string]map[*conn]bool{}, pats: map[string]map[*conn]bool{}, seq: map[string]uint64{}}
)

func init() {
	for i := range st.shards {
		st.shards[i].m = map[string]*entry{}
	}
}

type conn struct {
	nc         net.Conn
	wmu        sync.Mutex
	negotiated bool
	features   uint32
	clientID   [16]byte
	authed     bool
	recvCap    uint32 // client max_frame_body_recv
	pushCap    uint32
	subChans   map[string]bool
	subPats    map[string]bool
	v1subs     map[string]bool
	closed     atomic.Bool
}

func main() {
	flag.Parse()
	ln, err := net.Listen("tcp", *flagAddr)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if *flagTLSCert != "" {
		cert, err := tls.LoadX509KeyPair(*flagTLSCert, *flagTLSKey)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		cfg := &tls.Config{Certificates: []tls.Certificate{cert}}
		if *flagTLSCA != "" {
			pem, err := os.ReadFile(*flagTLSCA)
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(pem)
			cfg.ClientCAs = pool
			cfg.ClientAuth = tls.RequireAndVerifyClientCert
		}
		ln = tls.NewListener(ln, cfg)
	}
	fmt.Println("mockserver listening on", ln.Addr().String())
	for {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		if tcp, ok := nc.(*net.TCPConn); ok {
			_ = tcp.SetNoDelay(true)
		}
		connsTotal.Add(1)
		c := &conn{nc: nc, recvCap: maxFrame, pushCap: maxPush,
			subChans: map[string]bool{}, subPats: map[string]bool{}, v1subs: map[string]bool{}}
		go c.serve()
	}
}

func (c *conn) write(b []byte) {
	c.wmu.Lock()
	_, _ = c.nc.Write(b)
	c.wmu.Unlock()
}

func (c *conn) serve() {
	defer func() {
		c.closed.Store(true)
		ps.remove(c)
		_ = c.nc.Close()
	}()
	buf := make([]byte, 0, 16384)
	tmp := make([]byte, 16384)
	for {
		n, err := c.nc.Read(tmp)
		if n > 0 {
			buf = append(buf, tmp[:n]...)
			var out []byte
			var closeConn bool
			buf, out, closeConn = c.process(buf)
			if len(out) > 0 {
				c.write(out)
			}
			if closeConn {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// process consumes complete v1 lines / v2 frames from buf.
func (c *conn) process(buf []byte) ([]byte, []byte, bool) {
	var out []byte
	for len(buf) > 0 {
		if c.negotiated {
			total, ok, bad := frameLen(buf)
			if bad {
				return nil, out, true
			}
			if !ok {
				break
			}
			reply, closeConn := c.execFrame(buf[:total], false)
			out = append(out, reply...)
			buf = buf[total:]
			if closeConn {
				return buf, out, true
			}
			continue
		}
		// Pre-negotiation: binary HELLO (0x00) or v1 line.
		if buf[0] == 0x00 && !*flagV1Only && !*flagTextHello {
			total, ok, bad := frameLen(buf)
			if bad {
				return nil, out, true
			}
			if !ok {
				break
			}
			reply, closeConn := c.execHello(buf[:total])
			out = append(out, reply...)
			buf = buf[total:]
			if closeConn {
				return buf, out, true
			}
			continue
		}
		i := indexByte(buf, '\n')
		if i < 0 {
			if len(buf) > 8192 {
				return nil, out, true
			}
			break
		}
		line := strings.TrimRight(string(buf[:i]), "\r")
		buf = buf[i+1:]
		reply, closeConn := c.execLine(line)
		out = append(out, reply...)
		if closeConn {
			return buf, out, true
		}
	}
	return buf, out, false
}

func indexByte(b []byte, c byte) int {
	for i, x := range b {
		if x == c {
			return i
		}
	}
	return -1
}

// frameLen validates header (reserved bits, body cap).
func frameLen(buf []byte) (total int, ok bool, bad bool) {
	if len(buf) < 8 {
		return 0, false, false
	}
	if buf[1]&0xE8 != 0 {
		return 0, false, true
	}
	bodyLen := binary.LittleEndian.Uint32(buf[4:8])
	if bodyLen > maxFrame {
		return 0, false, true
	}
	total = 8 + int(bodyLen)
	if buf[1]&0x02 != 0 {
		total += 4
	}
	if len(buf) < total {
		return 0, false, false
	}
	return total, true, false
}

type reqFrame struct {
	op, flags byte
	key       string
	args      []byte
	id        uint32
	hasID     bool
	ext       map[byte][]byte
	raw       []byte
}

func parseReq(buf []byte) (*reqFrame, string) {
	f := &reqFrame{op: buf[0], flags: buf[1], raw: buf}
	keyLen := int(binary.LittleEndian.Uint16(buf[2:]))
	bodyLen := int(binary.LittleEndian.Uint32(buf[4:]))
	off := 8
	if f.flags&0x02 != 0 {
		f.hasID = true
		f.id = binary.LittleEndian.Uint32(buf[off:])
		off += 4
	}
	body := buf[off : off+bodyLen]
	if f.flags&0x10 != 0 {
		if len(body) < 2 {
			return nil, "ext truncated"
		}
		extLen := int(binary.LittleEndian.Uint16(body))
		if extLen < 2 || extLen > len(body) {
			return nil, "ext_len out of range"
		}
		f.ext = map[byte][]byte{}
		p := 2
		for p < extLen {
			if p+3 > extLen {
				return nil, "ext tlv truncated"
			}
			l := int(binary.LittleEndian.Uint16(body[p+1:]))
			if p+3+l > extLen {
				return nil, "ext tlv overrun"
			}
			typ := body[p]
			if _, dup := f.ext[typ]; dup {
				return nil, "duplicate ext"
			}
			if typ >= 0x80 {
				return nil, "critical ext"
			}
			f.ext[typ] = body[p+3 : p+3+l]
			p += 3 + l
		}
		body = body[extLen:]
	}
	if keyLen > len(body) {
		return nil, "key_len over body"
	}
	f.key = string(body[:keyLen])
	f.args = body[keyLen:]
	return f, ""
}

func replyFrame(typ byte, id uint32, hasID bool, ext []byte, body []byte) []byte {
	flags := byte(0)
	if hasID {
		flags |= 0x02
	}
	if ext != nil {
		flags |= 0x10
	}
	full := body
	if ext != nil {
		full = append(append([]byte{}, ext...), body...)
	}
	out := []byte{typ, flags, 0, 0}
	out = binary.LittleEndian.AppendUint32(out, uint32(len(full)))
	if hasID {
		out = binary.LittleEndian.AppendUint32(out, id)
	}
	return append(out, full...)
}

func extBlock(tlvs ...[]byte) []byte {
	if len(tlvs) == 0 {
		return nil
	}
	total := 2
	for _, t := range tlvs {
		total += len(t)
	}
	out := binary.LittleEndian.AppendUint16(nil, uint16(total))
	for _, t := range tlvs {
		out = append(out, t...)
	}
	return out
}

func tlv(typ byte, val []byte) []byte {
	out := []byte{typ}
	out = binary.LittleEndian.AppendUint16(out, uint16(len(val)))
	return append(out, val...)
}

func errReply(id uint32, hasID bool, code uint16, state byte, retryable bool, msg string, detail ...[]byte) []byte {
	body := binary.LittleEndian.AppendUint16(nil, code)
	body = append(body, state, boolByte(retryable))
	dl := 0
	for _, d := range detail {
		dl += len(d)
	}
	body = binary.LittleEndian.AppendUint16(body, uint16(dl))
	for _, d := range detail {
		body = append(body, d...)
	}
	body = append(body, msg...)
	return replyFrame(0x07, id, hasID, nil, body)
}

func boolByte(b bool) byte {
	if b {
		return 1
	}
	return 0
}

func intReply(id uint32, hasID bool, ext []byte, v int64) []byte {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(v))
	return replyFrame(0x02, id, hasID, ext, b[:])
}

func (c *conn) execHello(buf []byte) ([]byte, bool) {
	f, bad := parseReq(buf)
	if bad != "" || f.op != 0x00 {
		return errReply(0, false, 1, 0, false, "malformed HELLO"), true
	}
	body := append([]byte(f.key), f.args...)
	if len(body) < 40 {
		return errReply(f.id, f.hasID, 1, 0, false, "short HELLO"), true
	}
	protoMin := binary.LittleEndian.Uint16(body)
	protoMax := binary.LittleEndian.Uint16(body[2:])
	supported := binary.LittleEndian.Uint32(body[4:])
	required := binary.LittleEndian.Uint32(body[8:])
	recvFrame := binary.LittleEndian.Uint32(body[12:])
	recvValue := binary.LittleEndian.Uint32(body[16:])
	recvPush := binary.LittleEndian.Uint32(body[20:])
	copy(c.clientID[:], body[24:40])
	if recvFrame == 0 || recvValue == 0 || recvPush == 0 {
		return errReply(f.id, f.hasID, 1, 0, false, "zero limit"), true
	}
	if protoMin > 2 || protoMax < 2 {
		return errReply(f.id, f.hasID, 4, 0, false, "version"), true
	}
	if required&^features != 0 {
		miss := required &^ features
		return errReply(f.id, f.hasID, 5, 0, false, "feature",
			tlv(0x02, binary.LittleEndian.AppendUint32(nil, miss))), true
	}
	c.features = supported & features
	c.recvCap = min32(recvFrame, maxFrame)
	c.pushCap = min32(recvPush, maxPush)
	c.negotiated = true
	rb := make([]byte, 0, 72)
	rb = binary.LittleEndian.AppendUint16(rb, 2)
	rb = binary.LittleEndian.AppendUint32(rb, c.features)
	rb = binary.LittleEndian.AppendUint32(rb, maxKey)
	rb = binary.LittleEndian.AppendUint32(rb, min32(recvValue, maxValue))
	rb = binary.LittleEndian.AppendUint32(rb, c.recvCap)
	rb = binary.LittleEndian.AppendUint32(rb, maxBatch)
	rb = binary.LittleEndian.AppendUint32(rb, 1024)
	rb = binary.LittleEndian.AppendUint32(rb, maxFrame)
	rb = binary.LittleEndian.AppendUint32(rb, c.pushCap)
	rb = append(rb, 1, 3, boolByte(*flagAuth != ""), 0)
	rb = binary.LittleEndian.AppendUint64(rb, epoch)
	if c.features&(1<<5) != 0 {
		rb = binary.LittleEndian.AppendUint32(rb, 86400000)
	} else {
		rb = binary.LittleEndian.AppendUint32(rb, 0)
	}
	rb = append(rb, tlv(0x41, []byte("mock-1"))...)
	rb = append(rb, tlv(0x42, []byte("mock-2.2.1"))...)
	rb = append(rb, tlv(0x43, binary.LittleEndian.AppendUint32(nil, maxFrame))...)
	rb = append(rb, tlv(0x44, binary.LittleEndian.AppendUint32(nil, maxValue))...)
	return replyFrame(0x00, f.id, f.hasID, nil, rb), false
}

func min32(a, b uint32) uint32 {
	if a < b {
		return a
	}
	return b
}

var writeOps = map[byte]bool{
	0x03: true, 0x04: true, 0x05: true, 0x06: true, 0x07: true, 0x08: true,
	0x09: true, 0x0A: true, 0x0E: true, 0x10: true, 0x11: true,
	0x20: true, 0x22: true, 0x25: true, 0x28: true,
}

// dedup: scope clientID|key|idemkey -> stored reply + fingerprint
var dedupMu sync.Mutex
var dedup = map[string]dedupRec{}

type dedupRec struct {
	fp    [16]byte
	reply []byte
}

func (c *conn) execFrame(buf []byte, inBatch bool) ([]byte, bool) {
	opsTotal.Add(1)
	f, bad := parseReq(buf)
	if bad != "" {
		code := uint16(1)
		if bad == "critical ext" {
			code = 3
		}
		return errReply(0, false, code, 0, false, bad), false
	}
	quiet := f.flags&0x01 != 0
	// Feature gating (spec 15).
	if f.hasID && c.features&(1<<3) == 0 {
		return errReply(f.id, true, 5, 0, false, "HAS_ID not negotiated"), false
	}
	if quiet && c.features&(1<<2) == 0 {
		return errReply(f.id, f.hasID, 5, 0, false, "QUIET not negotiated"), false
	}
	if f.op == 0x17 && c.features&(1<<0) == 0 {
		return errReply(f.id, f.hasID, 5, 0, false, "BATCH not negotiated"), false
	}
	if (f.op == 0x13 || f.op == 0x14) && c.features&(1<<1) == 0 && false {
		// PUSH_SAME_CONN gates same-conn push; mock always allows
		// dedicated subscribe conns, so no rejection here.
	}
	for typ := range f.ext {
		switch typ {
		case 0x01:
			if c.features&(1<<6) == 0 {
				return errReply(f.id, f.hasID, 5, 0, false, "DURABILITY_LEVELS not negotiated"), false
			}
		case 0x02:
			if c.features&(1<<4) == 0 {
				return errReply(f.id, f.hasID, 5, 0, false, "DEADLINE not negotiated"), false
			}
		case 0x03:
			if c.features&(1<<5) == 0 {
				return errReply(f.id, f.hasID, 5, 0, false, "IDEMPOTENCY not negotiated"), false
			}
		}
	}
	if quiet && !writeOps[f.op] && f.op != 0x12 {
		return errReply(f.id, f.hasID, 1, 0, false, "QUIET illegal on this op"), false
	}
	if *flagAuth != "" && !c.authed && f.op != 0x00 && f.op != 0x19 && f.op != 0x01 && f.op != 0x1A {
		if quiet {
			return nil, false
		}
		return errReply(f.id, f.hasID, 8, 0, false, "unauthenticated"), false
	}
	// Deadline already expired -> NOT_EXECUTED drop.
	if v, ok := f.ext[0x02]; ok && len(v) == 4 && binary.LittleEndian.Uint32(v) == 0 {
		if quiet {
			return nil, false
		}
		return errReply(f.id, f.hasID, 12, 0, true, "deadline exceeded"), false
	}
	// Durability validation.
	durLevel := 1
	if v, ok := f.ext[0x01]; ok {
		if len(v) != 1 || v[0] > 3 {
			return errReply(f.id, f.hasID, 1, 0, false, "bad durability"), false
		}
		durLevel = int(v[0])
	}
	// Idempotency (single-key W only).
	var dedupKey string
	var fp [16]byte
	if v, ok := f.ext[0x03]; ok {
		if !writeOps[f.op] || f.op == 0x28 || len(v) != 16 {
			return errReply(f.id, f.hasID, 1, 0, false, "idempotency illegal here"), false
		}
		h := sha256.New()
		h.Write([]byte{f.op})
		h.Write([]byte(f.key))
		h.Write(f.args)
		copy(fp[:], h.Sum(nil))
		dedupKey = string(c.clientID[:]) + "|" + f.key + "|" + string(v)
		dedupMu.Lock()
		if rec, hit := dedup[dedupKey]; hit {
			dedupMu.Unlock()
			if rec.fp != fp {
				return errReply(f.id, f.hasID, 16, 0, false, "idempotency conflict"), false
			}
			if quiet {
				return nil, false
			}
			return withDeduped(rec.reply, f), false
		}
		dedupMu.Unlock()
	}

	reply, closeConn := c.dispatch(f, durLevel, inBatch)
	if dedupKey != "" && reply != nil {
		dedupMu.Lock()
		dedup[dedupKey] = dedupRec{fp: fp, reply: append([]byte(nil), reply...)}
		dedupMu.Unlock()
	}
	if quiet {
		return nil, closeConn
	}
	return reply, closeConn
}

// withDeduped replays a stored reply with DEDUPED=1 ext and the new id.
func withDeduped(stored []byte, f *reqFrame) []byte {
	// stored frame: parse header, rebuild with ext.
	typ := stored[0]
	flags := stored[1]
	bodyLen := int(binary.LittleEndian.Uint32(stored[4:]))
	off := 8
	if flags&0x02 != 0 {
		off += 4
	}
	body := stored[off : off+bodyLen]
	if flags&0x10 != 0 && len(body) >= 2 {
		body = body[int(binary.LittleEndian.Uint16(body)):]
	}
	return replyFrame(typ, f.id, f.hasID, extBlock(tlv(0x43, []byte{1})), body)
}

func (c *conn) durExt(f *reqFrame, level int) []byte {
	if writeOps[f.op] && c.features&(1<<6) != 0 {
		return extBlock(tlv(0x41, []byte{byte(level)}))
	}
	return nil
}

func memberArg(args []byte) (string, bool) {
	if len(args) < 2 {
		return "", false
	}
	l := int(binary.LittleEndian.Uint16(args))
	if 2+l != len(args) {
		return "", false
	}
	return string(args[2:]), true
}

func (c *conn) dispatch(f *reqFrame, durLevel int, inBatch bool) ([]byte, bool) {
	id, hasID := f.id, f.hasID
	ext := c.durExt(f, durLevel)
	malformed := func(msg string) ([]byte, bool) {
		return errReply(id, hasID, 1, 0, false, msg), false
	}
	typeErr := func() ([]byte, bool) {
		return errReply(id, hasID, 14, 3, false, "type error"), false
	}
	if inBatch && (f.op == 0x17 || f.op == 0x00 || f.op == 0x1A || f.op == 0x13 || f.op == 0x14) {
		return errReply(id, hasID, 1, 0, false, "illegal in batch"), false
	}
	sh := st.shardFor(f.key)
	switch f.op {
	case 0x00: // HELLO again
		return errReply(id, hasID, 7, 0, false, "already negotiated"), false
	case 0x01: // PING
		if len(f.args) == 0 && f.key == "" {
			return replyFrame(0x00, id, hasID, nil, nil), false
		}
		return replyFrame(0x01, id, hasID, nil, append([]byte(f.key), f.args...)), false
	case 0x02: // GET
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return replyFrame(0x04, id, hasID, nil, nil), false
		}
		if e.kind != 's' {
			return typeErr()
		}
		if e.isCtr {
			return replyFrame(0x01, id, hasID, nil, []byte(strconv.FormatInt(e.counter, 10))), false
		}
		return replyFrame(0x01, id, hasID, nil, []byte(e.str)), false
	case 0x03: // SET
		if len(f.args) > maxValue {
			return errReply(id, hasID, 10, 0, false, "value too large"), false
		}
		sh.mu.Lock()
		sh.m[f.key] = &entry{kind: 's', str: string(f.args)}
		sh.mu.Unlock()
		return replyFrame(0x00, id, hasID, ext, nil), false
	case 0x04: // DEL
		sh.mu.Lock()
		existed := sh.get(f.key) != nil
		delete(sh.m, f.key)
		sh.mu.Unlock()
		return intReply(id, hasID, ext, boolInt(existed)), false
	case 0x05, 0x06, 0x07: // INCR/INCRBY/DECRBY
		delta := int64(1)
		if f.op != 0x05 {
			if len(f.args) != 8 {
				return malformed("delta must be i64")
			}
			delta = int64(binary.LittleEndian.Uint64(f.args))
			if f.op == 0x07 {
				if delta == -9223372036854775808 {
					return errReply(id, hasID, 15, 0, false, "overflow"), false
				}
				delta = -delta
			}
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			e = &entry{kind: 's', isCtr: true}
			sh.m[f.key] = e
		}
		if e.kind != 's' {
			return typeErr()
		}
		if !e.isCtr {
			n, err := strconv.ParseInt(e.str, 10, 64)
			if err != nil {
				return typeErr()
			}
			e.counter, e.isCtr = n, true
		}
		if (delta > 0 && e.counter > 9223372036854775807-delta) ||
			(delta < 0 && e.counter < -9223372036854775808-delta) {
			return errReply(id, hasID, 15, 0, false, "overflow"), false
		}
		e.counter += delta
		return intReply(id, hasID, ext, e.counter), false
	case 0x08: // SETCTR
		if len(f.args) != 8 {
			return malformed("value must be i64")
		}
		sh.mu.Lock()
		sh.m[f.key] = &entry{kind: 's', isCtr: true, counter: int64(binary.LittleEndian.Uint64(f.args))}
		sh.mu.Unlock()
		return replyFrame(0x00, id, hasID, ext, nil), false
	case 0x09, 0x0A, 0x0B: // ADDSET/DELSET/HASSET
		member, ok := memberArg(f.args)
		if !ok {
			return malformed("member arg")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if f.op == 0x09 {
			if e == nil {
				e = &entry{kind: 't', set: map[string]bool{}}
				sh.m[f.key] = e
			}
			if e.kind != 't' {
				return typeErr()
			}
			added := !e.set[member]
			e.set[member] = true
			return intReply(id, hasID, ext, boolInt(added)), false
		}
		if e == nil {
			if f.op == 0x0B {
				return replyFrame(0x03, id, hasID, nil, []byte{0}), false
			}
			return intReply(id, hasID, ext, 0), false
		}
		if e.kind != 't' {
			return typeErr()
		}
		if f.op == 0x0B {
			return replyFrame(0x03, id, hasID, nil, []byte{boolByte(e.set[member])}), false
		}
		removed := e.set[member]
		delete(e.set, member)
		return intReply(id, hasID, ext, boolInt(removed)), false
	case 0x0C: // CARD
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return intReply(id, hasID, nil, 0), false
		}
		if e.kind != 't' {
			return typeErr()
		}
		return intReply(id, hasID, nil, int64(len(e.set))), false
	case 0x0D: // MEMBERS cursor=offset
		if len(f.args) != 12 {
			return malformed("cursor+count")
		}
		cursor := binary.LittleEndian.Uint64(f.args)
		count := binary.LittleEndian.Uint32(f.args[8:])
		if count == 0 || count > 10000 {
			return malformed("count 1..10000")
		}
		sh.mu.Lock()
		e := sh.get(f.key)
		var members []string
		if e != nil {
			if e.kind != 't' {
				sh.mu.Unlock()
				return typeErr()
			}
			for m := range e.set {
				members = append(members, m)
			}
		}
		sh.mu.Unlock()
		sort.Strings(members)
		return pageReply(id, hasID, members, cursor, count), false
	case 0x0E: // EXPIRE ttl_ms
		if len(f.args) != 8 {
			return malformed("ttl i64")
		}
		ttl := int64(binary.LittleEndian.Uint64(f.args))
		if ttl <= 0 || ttl > 2147483647 {
			return malformed("ttl range")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return replyFrame(0x03, id, hasID, ext, []byte{0}), false
		}
		e.expire = time.Now().Add(time.Duration(ttl) * time.Millisecond)
		return replyFrame(0x03, id, hasID, ext, []byte{1}), false
	case 0x0F: // TTL
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return intReply(id, hasID, nil, -2), false
		}
		if e.expire.IsZero() {
			return intReply(id, hasID, nil, -1), false
		}
		return intReply(id, hasID, nil, time.Until(e.expire).Milliseconds()), false
	case 0x10: // SETEX
		if len(f.args) < 8 {
			return malformed("ttl+value")
		}
		ttl := int64(binary.LittleEndian.Uint64(f.args))
		if ttl <= 0 || ttl > 2147483647 {
			return malformed("ttl range")
		}
		sh.mu.Lock()
		sh.m[f.key] = &entry{kind: 's', str: string(f.args[8:]),
			expire: time.Now().Add(time.Duration(ttl) * time.Millisecond)}
		sh.mu.Unlock()
		return replyFrame(0x00, id, hasID, ext, nil), false
	case 0x11: // ADDSETEX
		if len(f.args) < 10 {
			return malformed("ttl+member")
		}
		ttl := int64(binary.LittleEndian.Uint64(f.args))
		member, ok := memberArg(f.args[8:])
		if !ok || ttl <= 0 {
			return malformed("ttl+member")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			e = &entry{kind: 't', set: map[string]bool{}}
			sh.m[f.key] = e
		}
		if e.kind != 't' {
			return typeErr()
		}
		e.set[member] = true
		e.expire = time.Now().Add(time.Duration(ttl) * time.Millisecond)
		return replyFrame(0x00, id, hasID, ext, nil), false
	case 0x12: // PUBLISH (key=channel)
		if uint32(len(f.args)) > c.pushCap {
			return errReply(id, hasID, 10, 0, false, "push payload too large",
				tlv(0x03, []byte("max_push_payload"))), false
		}
		n := ps.publish(f.key, f.args)
		return intReply(id, hasID, nil, int64(n)), false
	case 0x13, 0x14: // SUBSCRIBE/PSUBSCRIBE
		ps.subscribe(c, f.key, f.op == 0x14)
		return replyFrame(0x00, id, hasID, nil, nil), false
	case 0x15: // UNSUBSCRIBE
		ps.unsubscribe(c, f.key)
		return replyFrame(0x00, id, hasID, nil, nil), false
	case 0x16: // CHANNELS
		chans := ps.channels(f.key)
		return arrayReply(id, hasID, chans), false
	case 0x17: // BATCH
		return c.execBatch(f, durLevel), false
	case 0x18: // STATS
		return statsReply(id, hasID), false
	case 0x19: // AUTH
		if *flagAuth == "" || string(f.args) == *flagAuth {
			c.authed = true
			return replyFrame(0x00, id, hasID, nil, nil), false
		}
		return errReply(id, hasID, 8, 0, false, "unauthenticated"), false
	case 0x1A: // QUIT
		return replyFrame(0x00, id, hasID, nil, nil), true
	case 0x1B: // CANCEL: mock executes inline, target never queued
		return intReply(id, hasID, nil, 0), false
	case 0x20: // HSET
		field, rest, ok := memberPrefix(f.args)
		if !ok {
			return malformed("field")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			e = &entry{kind: 'h', hash: map[string]string{}}
			sh.m[f.key] = e
		}
		if e.kind != 'h' {
			return typeErr()
		}
		e.hash[field] = string(rest)
		return replyFrame(0x00, id, hasID, ext, nil), false
	case 0x21: // HGET
		field, ok := memberArg(f.args)
		if !ok {
			return malformed("field")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return replyFrame(0x04, id, hasID, nil, nil), false
		}
		if e.kind != 'h' {
			return typeErr()
		}
		v, ok := e.hash[field]
		if !ok {
			return replyFrame(0x04, id, hasID, nil, nil), false
		}
		return replyFrame(0x01, id, hasID, nil, []byte(v)), false
	case 0x22: // HDEL
		field, ok := memberArg(f.args)
		if !ok {
			return malformed("field")
		}
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return intReply(id, hasID, ext, 0), false
		}
		if e.kind != 'h' {
			return typeErr()
		}
		_, existed := e.hash[field]
		delete(e.hash, field)
		return intReply(id, hasID, ext, boolInt(existed)), false
	case 0x23: // HGETALL
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		body := binary.LittleEndian.AppendUint32(nil, 0)
		if e != nil {
			if e.kind != 'h' {
				return typeErr()
			}
			body = binary.LittleEndian.AppendUint32(nil, uint32(len(e.hash)))
			for k, v := range e.hash {
				body = binary.LittleEndian.AppendUint16(body, uint16(len(k)))
				body = append(body, k...)
				body = append(body, 1)
				body = binary.LittleEndian.AppendUint32(body, uint32(len(v)))
				body = append(body, v...)
			}
		}
		return replyFrame(0x06, id, hasID, nil, body), false
	case 0x24: // HLEN
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			return intReply(id, hasID, nil, 0), false
		}
		if e.kind != 'h' {
			return typeErr()
		}
		return intReply(id, hasID, nil, int64(len(e.hash))), false
	case 0x25: // HINCRBY
		field, rest, ok := memberPrefix(f.args)
		if !ok || len(rest) != 8 {
			return malformed("field+delta")
		}
		delta := int64(binary.LittleEndian.Uint64(rest))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(f.key)
		if e == nil {
			e = &entry{kind: 'h', hash: map[string]string{}}
			sh.m[f.key] = e
		}
		if e.kind != 'h' {
			return typeErr()
		}
		cur, _ := strconv.ParseInt(e.hash[field], 10, 64)
		cur += delta
		e.hash[field] = strconv.FormatInt(cur, 10)
		return intReply(id, hasID, ext, cur), false
	case 0x26: // SCAN prefix in key
		if len(f.args) != 12 {
			return malformed("cursor+count")
		}
		cursor := binary.LittleEndian.Uint64(f.args)
		count := binary.LittleEndian.Uint32(f.args[8:])
		if count == 0 || count > 10000 {
			return malformed("count")
		}
		var keys []string
		for i := range st.shards {
			shard := &st.shards[i]
			shard.mu.Lock()
			for k, e := range shard.m {
				if !e.expired() && strings.HasPrefix(k, f.key) {
					keys = append(keys, k)
				}
			}
			shard.mu.Unlock()
		}
		sort.Strings(keys)
		return pageReply(id, hasID, keys, cursor, count), false
	case 0x27: // MGET
		keys, ok := parseMGet(f.args)
		if !ok {
			return malformed("mget body")
		}
		body := binary.LittleEndian.AppendUint32(nil, uint32(len(keys)))
		for _, k := range keys {
			s := st.shardFor(k)
			s.mu.Lock()
			e := s.get(k)
			if e == nil || e.kind != 's' {
				body = append(body, 0)
				body = binary.LittleEndian.AppendUint32(body, 0)
			} else {
				v := e.str
				if e.isCtr {
					v = strconv.FormatInt(e.counter, 10)
				}
				body = append(body, 1)
				body = binary.LittleEndian.AppendUint32(body, uint32(len(v)))
				body = append(body, v...)
			}
			s.mu.Unlock()
		}
		return replyFrame(0x05, id, hasID, nil, body), false
	case 0x28: // MSET
		pairs, ok := parseMSet(f.args)
		if !ok {
			return errReply(id, hasID, 1, 0, false, "mset body",
				tlv(0x01, binary.LittleEndian.AppendUint32(nil, 0))), false
		}
		applied := 0
		bitmap := make([]byte, (len(pairs)+7)/8)
		for i, p := range pairs {
			s := st.shardFor(p[0])
			s.mu.Lock()
			if e := s.get(p[0]); e != nil && e.kind != 's' {
				s.mu.Unlock()
				continue // partial: type conflict at this position
			}
			s.m[p[0]] = &entry{kind: 's', str: p[1]}
			s.mu.Unlock()
			applied++
			bitmap[i/8] |= 1 << (i % 8)
		}
		if applied != len(pairs) {
			return errReply(id, hasID, 14, 2, false, "partial",
				tlv(0x01, binary.LittleEndian.AppendUint32(nil, uint32(applied))),
				tlv(0x06, bitmap)), false
		}
		return intReply(id, hasID, ext, int64(applied)), false
	}
	return errReply(id, hasID, 2, 0, false, "unknown op"), false
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

func memberPrefix(args []byte) (string, []byte, bool) {
	if len(args) < 2 {
		return "", nil, false
	}
	l := int(binary.LittleEndian.Uint16(args))
	if 2+l > len(args) {
		return "", nil, false
	}
	return string(args[2 : 2+l]), args[2+l:], true
}

func pageReply(id uint32, hasID bool, items []string, cursor uint64, count uint32) []byte {
	start := int(cursor)
	if start > len(items) {
		start = len(items)
	}
	end := start + int(count)
	if end > len(items) {
		end = len(items)
	}
	next := uint64(0)
	if end < len(items) {
		next = uint64(end)
	}
	body := binary.LittleEndian.AppendUint64(nil, next)
	body = append(body, arrayBody(items[start:end])...)
	return replyFrame(0x05, id, hasID, nil, body)
}

func arrayBody(items []string) []byte {
	body := binary.LittleEndian.AppendUint32(nil, uint32(len(items)))
	for _, it := range items {
		body = append(body, 1)
		body = binary.LittleEndian.AppendUint32(body, uint32(len(it)))
		body = append(body, it...)
	}
	return body
}

func arrayReply(id uint32, hasID bool, items []string) []byte {
	return replyFrame(0x05, id, hasID, nil, arrayBody(items))
}

func statsReply(id uint32, hasID bool) []byte {
	keys := 0
	for i := range st.shards {
		st.shards[i].mu.Lock()
		keys += len(st.shards[i].m)
		st.shards[i].mu.Unlock()
	}
	stats := map[string]int64{
		"ops_total":   opsTotal.Load(),
		"conns_total": connsTotal.Load(),
		"keys":        int64(keys),
		"uptime_ms":   time.Since(startTime).Milliseconds(),
	}
	body := binary.LittleEndian.AppendUint32(nil, uint32(len(stats)))
	for k, v := range stats {
		body = binary.LittleEndian.AppendUint16(body, uint16(len(k)))
		body = append(body, k...)
		body = append(body, 2)
		body = binary.LittleEndian.AppendUint32(body, 8)
		body = binary.LittleEndian.AppendUint64(body, uint64(v))
	}
	return replyFrame(0x06, id, hasID, nil, body)
}

func parseMGet(args []byte) ([]string, bool) {
	if len(args) < 4 {
		return nil, false
	}
	count := binary.LittleEndian.Uint32(args)
	if count == 0 || count > 10000 {
		return nil, false
	}
	p := 4
	keys := make([]string, 0, count)
	for i := uint32(0); i < count; i++ {
		if p+2 > len(args) {
			return nil, false
		}
		kl := int(binary.LittleEndian.Uint16(args[p:]))
		p += 2
		if p+kl > len(args) || kl == 0 || kl > maxKey {
			return nil, false
		}
		keys = append(keys, string(args[p:p+kl]))
		p += kl
	}
	return keys, p == len(args)
}

func parseMSet(args []byte) ([][2]string, bool) {
	if len(args) < 4 {
		return nil, false
	}
	count := binary.LittleEndian.Uint32(args)
	if count == 0 || count > 10000 {
		return nil, false
	}
	p := 4
	pairs := make([][2]string, 0, count)
	for i := uint32(0); i < count; i++ {
		if p+2 > len(args) {
			return nil, false
		}
		kl := int(binary.LittleEndian.Uint16(args[p:]))
		p += 2
		if p+kl+4 > len(args) || kl == 0 || kl > maxKey {
			return nil, false
		}
		k := string(args[p : p+kl])
		p += kl
		vl := int(binary.LittleEndian.Uint32(args[p:]))
		p += 4
		if p+vl > len(args) || vl > maxValue {
			return nil, false
		}
		pairs = append(pairs, [2]string{k, string(args[p : p+vl])})
		p += vl
	}
	return pairs, p == len(args)
}

// execBatch validates tiling first (nothing executes on framing
// error), then runs sub-ops in order, one slot per non-quiet sub-op,
// splitting BATCH_REPLY with MORE when over the client's recv cap.
func (c *conn) execBatch(f *reqFrame, durLevel int) []byte {
	if f.key != "" {
		return errReply(f.id, f.hasID, 1, 0, false, "batch key_len must be 0")
	}
	if f.flags&0x01 != 0 {
		return errReply(f.id, f.hasID, 1, 0, false, "QUIET on outer BATCH")
	}
	body := f.args
	var subs [][]byte
	for len(body) > 0 {
		total, ok, bad := frameLen(body)
		if bad || !ok || total > len(body) {
			return errReply(f.id, f.hasID, 1, 0, false, "batch tiling")
		}
		subs = append(subs, body[:total])
		body = body[total:]
	}
	if len(subs) > maxBatch {
		return errReply(f.id, f.hasID, 10, 0, false, "batch too large")
	}
	var slots [][]byte
	for _, sub := range subs {
		reply, _ := c.execFrame(sub, true)
		if reply != nil {
			slots = append(slots, reply)
		}
	}
	// Split into BATCH_REPLY frames under recvCap.
	var out []byte
	var chunk []byte
	flush := func(more bool) {
		flags := byte(0)
		if f.hasID {
			flags |= 0x02
		}
		if more {
			flags |= 0x04
		}
		hdr := []byte{0x09, flags, 0, 0}
		hdr = binary.LittleEndian.AppendUint32(hdr, uint32(len(chunk)))
		if f.hasID {
			hdr = binary.LittleEndian.AppendUint32(hdr, f.id)
		}
		out = append(out, hdr...)
		out = append(out, chunk...)
		chunk = nil
	}
	for i, slot := range slots {
		if len(chunk) > 0 && uint32(len(chunk)+len(slot)) > c.recvCap {
			flush(true)
		}
		if uint32(len(slot)) > c.recvCap {
			slot = errReply(0, false, 10, 3, false, "slot too large")
		}
		chunk = append(chunk, slot...)
		_ = i
	}
	flush(false)
	return out
}

// ---- pub/sub ----

func (p *pubsub) subscribe(c *conn, channel string, pattern bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	m := p.subs
	if pattern {
		m = p.pats
		c.subPats[channel] = true
	} else {
		c.subChans[channel] = true
	}
	if m[channel] == nil {
		m[channel] = map[*conn]bool{}
	}
	m[channel][c] = true
}

func (p *pubsub) unsubscribe(c *conn, channel string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if channel == "" {
		for ch := range c.subChans {
			delete(p.subs[ch], c)
		}
		for pat := range c.subPats {
			delete(p.pats[pat], c)
		}
		c.subChans = map[string]bool{}
		c.subPats = map[string]bool{}
		return
	}
	delete(p.subs[channel], c)
	delete(p.pats[channel], c)
	delete(c.subChans, channel)
	delete(c.subPats, channel)
}

func (p *pubsub) remove(c *conn) {
	p.unsubscribe(c, "")
}

func globMatch(pattern, s string) bool {
	// * and ? only, iterative.
	px, sx := 0, 0
	star, mark := -1, 0
	for sx < len(s) {
		if px < len(pattern) && (pattern[px] == '?' || pattern[px] == s[sx]) {
			px++
			sx++
		} else if px < len(pattern) && pattern[px] == '*' {
			star, mark = px, sx
			px++
		} else if star >= 0 {
			px = star + 1
			mark++
			sx = mark
		} else {
			return false
		}
	}
	for px < len(pattern) && pattern[px] == '*' {
		px++
	}
	return px == len(pattern)
}

// publish assigns seq and enqueues under the sequencer lock (spec
// 21 serialized delivery). Returns subscribers enqueued.
func (p *pubsub) publish(channel string, payload []byte) int {
	p.mu.Lock()
	p.seq[channel]++
	seq := p.seq[channel]
	type target struct {
		c       *conn
		pattern string
	}
	var targets []target
	for c := range p.subs[channel] {
		targets = append(targets, target{c, ""})
	}
	for pat, conns := range p.pats {
		if globMatch(pat, channel) {
			for c := range conns {
				targets = append(targets, target{c, pat})
			}
		}
	}
	// v1 subscribers get ! deliveries (counted separately below).
	n := 0
	for _, t := range targets {
		if !t.c.negotiated {
			continue
		}
		body := binary.LittleEndian.AppendUint16(nil, uint16(len(channel)))
		body = append(body, channel...)
		body = binary.LittleEndian.AppendUint16(body, uint16(len(t.pattern)))
		body = append(body, t.pattern...)
		body = binary.LittleEndian.AppendUint64(body, seq)
		body = binary.LittleEndian.AppendUint64(body, epoch)
		body = append(body, payload...)
		t.c.write(replyFrame(0x08, 0, false, nil, body))
		n++
	}
	p.mu.Unlock()
	// v1 delivery outside lock.
	ps.mu.Lock()
	var v1 []*conn
	for c := range p.subs[channel] {
		if !c.negotiated {
			v1 = append(v1, c)
		}
	}
	ps.mu.Unlock()
	for _, c := range v1 {
		c.write([]byte(fmt.Sprintf("!%s %s\n", channel, payload)))
		n++
	}
	return n
}

func (p *pubsub) channels(pattern string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for ch, conns := range p.subs {
		if len(conns) > 0 && (pattern == "" || globMatch(pattern, ch)) {
			out = append(out, ch)
		}
	}
	sort.Strings(out)
	return out
}

// ---- v1 line protocol ----

func validToken(s string) bool {
	if len(s) == 0 || len(s) > 256 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func (c *conn) execLine(line string) ([]byte, bool) {
	opsTotal.Add(1)
	parts := strings.Split(line, " ")
	cmd := parts[0]
	arg := func(i int) string {
		if i < len(parts) {
			return parts[i]
		}
		return ""
	}
	errLine := func(msg string) ([]byte, bool) {
		return []byte("-ERR " + msg + "\n"), false
	}
	switch cmd {
	case "HELLO":
		if arg(1) == "2" && !*flagV1Only {
			// Text entry: reply with a v2 HELLO frame using
			// defaults; a following binary HELLO gets
			// ALREADY_NEGOTIATED via execFrame dispatch.
			c.features = features
			c.negotiated = true
			rb := make([]byte, 0, 72)
			rb = binary.LittleEndian.AppendUint16(rb, 2)
			rb = binary.LittleEndian.AppendUint32(rb, features)
			rb = binary.LittleEndian.AppendUint32(rb, maxKey)
			rb = binary.LittleEndian.AppendUint32(rb, maxValue)
			rb = binary.LittleEndian.AppendUint32(rb, maxFrame)
			rb = binary.LittleEndian.AppendUint32(rb, maxBatch)
			rb = binary.LittleEndian.AppendUint32(rb, 1024)
			rb = binary.LittleEndian.AppendUint32(rb, maxFrame)
			rb = binary.LittleEndian.AppendUint32(rb, maxPush)
			rb = append(rb, 1, 3, boolByte(*flagAuth != ""), 0)
			rb = binary.LittleEndian.AppendUint64(rb, epoch)
			rb = binary.LittleEndian.AppendUint32(rb, 86400000)
			rb = append(rb, tlv(0x43, binary.LittleEndian.AppendUint32(nil, maxFrame))...)
			rb = append(rb, tlv(0x44, binary.LittleEndian.AppendUint32(nil, maxValue))...)
			return replyFrame(0x00, 0, false, nil, rb), false
		}
		return errLine("unknown command")
	case "PING":
		return []byte("+PONG\n"), false
	case "QUIT":
		return nil, true
	case "SET":
		if !validToken(arg(1)) || arg(2) == "" || len(arg(2)) > 4096 {
			return errLine("invalid token")
		}
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		sh.m[arg(1)] = &entry{kind: 's', str: arg(2)}
		sh.mu.Unlock()
		return []byte("+OK\n"), false
	case "GET":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if e == nil || e.kind != 's' {
			return []byte("$-1\n"), false
		}
		if e.isCtr {
			return []byte("$" + strconv.FormatInt(e.counter, 10) + "\n"), false
		}
		return []byte("$" + e.str + "\n"), false
	case "DEL":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		existed := sh.get(arg(1)) != nil
		delete(sh.m, arg(1))
		sh.mu.Unlock()
		return []byte(":" + strconv.FormatInt(boolInt(existed), 10) + "\n"), false
	case "INCR", "INCRBY", "DECR":
		delta := int64(1)
		if cmd != "INCR" {
			n, err := strconv.ParseInt(arg(2), 10, 64)
			if err != nil {
				return errLine("not an integer")
			}
			delta = n
			if cmd == "DECR" {
				delta = -n
			}
		}
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if e == nil {
			e = &entry{kind: 's', isCtr: true}
			sh.m[arg(1)] = e
		}
		if e.kind != 's' {
			return errLine("type error")
		}
		if !e.isCtr {
			n, err := strconv.ParseInt(e.str, 10, 64)
			if err != nil {
				return errLine("not an integer")
			}
			e.counter, e.isCtr = n, true
		}
		e.counter += delta
		return []byte(":" + strconv.FormatInt(e.counter, 10) + "\n"), false
	case "ADDSET", "HASSET", "DELSET":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if cmd == "ADDSET" {
			if e == nil {
				e = &entry{kind: 't', set: map[string]bool{}}
				sh.m[arg(1)] = e
			}
			if e.kind != 't' {
				return errLine("type error")
			}
			e.set[arg(2)] = true
			return []byte("+OK\n"), false
		}
		if e == nil || e.kind != 't' {
			return []byte(":0\n"), false
		}
		if cmd == "HASSET" {
			return []byte(":" + strconv.FormatInt(boolInt(e.set[arg(2)]), 10) + "\n"), false
		}
		removed := e.set[arg(2)]
		delete(e.set, arg(2))
		return []byte(":" + strconv.FormatInt(boolInt(removed), 10) + "\n"), false
	case "CARD":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if e == nil || e.kind != 't' {
			return []byte(":0\n"), false
		}
		return []byte(":" + strconv.Itoa(len(e.set)) + "\n"), false
	case "MEMBERS":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		e := sh.get(arg(1))
		var members []string
		if e != nil && e.kind == 't' {
			for m := range e.set {
				members = append(members, m)
			}
		}
		sh.mu.Unlock()
		sort.Strings(members)
		out := "*" + strconv.Itoa(len(members)) + "\n"
		for _, m := range members {
			out += "$" + m + "\n"
		}
		return []byte(out), false
	case "EXPIRE":
		secs, err := strconv.ParseInt(arg(2), 10, 64)
		if err != nil {
			return errLine("not an integer")
		}
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if e == nil {
			return []byte(":0\n"), false
		}
		e.expire = time.Now().Add(time.Duration(secs) * time.Second)
		return []byte(":1\n"), false
	case "TTL":
		sh := st.shardFor(arg(1))
		sh.mu.Lock()
		defer sh.mu.Unlock()
		e := sh.get(arg(1))
		if e == nil {
			return []byte(":-2\n"), false
		}
		if e.expire.IsZero() {
			return []byte(":-1\n"), false
		}
		return []byte(":" + strconv.FormatInt(int64(time.Until(e.expire).Seconds()), 10) + "\n"), false
	case "PUBLISH":
		n := ps.publish(arg(1), []byte(arg(2)))
		return []byte(":" + strconv.Itoa(n) + "\n"), false
	case "SUBSCRIBE":
		ps.subscribe(c, arg(1), false)
		c.v1subs[arg(1)] = true
		return []byte("+OK " + strconv.Itoa(len(c.v1subs)) + "\n"), false
	}
	return errLine("unknown command")
}

var _ = io.EOF
